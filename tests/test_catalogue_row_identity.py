"""A stored catalogue row and the instrument it stands for.

The catalogue (the universes in DuckDB) is the table every symbol and conId is
read from: `buy BHP`, `approve` of a pinned conId, the strategy runtime's
subscriptions. This file follows a row from the writer that stores it to the
contract an order is built from, one security type at a time (G100), and pins
the accessor's own identity decisions - int vs text, the exchange and type
filters, `TICKER.EXCHANGE`, one row per identical definition, the type ranking -
which at bb94882 no mutation run measured.

Each of those decisions compares WHOLE values, and that is stated separately
(the NEAR MISSES sections): a text that is part of a stored ticker, venue,
security type or conId, or one keystroke away from it, names nothing. `BH` is
not BHP, `TSE` (Toronto) is not TSEJ (Tokyo), 439 is not conId 4391. Shown at
the accessor, at trader_service, through the SDK and through dispatched
commands, by examples on a DuckDB file and for generated catalogues whose
tickers, venues, types and conIds are parts of one another. The SDK's listing
predicate never looks at the symbol, so on the order path the catalogue's
ticker comparison is the only thing between a mistyped ticker and an order for
its neighbour. (The one place where a whole value is NOT compared - a text with
a dot and no exchange - is the two defects the NEW-WP-27 xfails name.)

However LONG the part is - shown for tickers of up to SIXTEEN characters, the
longest any test here stores, without a dot (the LONG TICKERS section) and
with one (``DOTTED_TICKERS``); the pool the generated catalogues draw from
stops at seven and holds no dot - and for conIds of up to ten digits, as
many as a conId can have; a lookup that changes its mind only for a longer
ticker is not told apart - and whether or not it is a word: `BRK` is the first
word of `BRK B` and not that share, `GOOG` is four of GOOGL's five characters
and another listing, `JPM P` is five of the seven of `JPM PRC` and nothing,
`SCHW PR` is seven of the eight of `SCHW PRD`.
Which near miss a generated catalogue is asked is a draw, so three things do
not depend on one: named examples for those shapes; every proper part of every
name a generated catalogue stores, asked in every example; and sweeps over the
whole pool the catalogues are drawn from, which draw nothing (the NEAR MISSES
FOR THE WHOLE POOL section).

A STORED ticker with a dot is a whole value like any other: `BA.` is BAE
Systems, and `BA` - the text before its dot - is Boeing, as `BRK` is not
`BRK B`. The dotted tickers have examples of their own, which ask them with
their exchange stated and their dot-free parts bare (the generated catalogues
ask every name bare and hold none).
That is shown for a ticker with a dot of these sizes, and of no other:
  - named ones: `BA.`, `BT.A`, `RCI.B`, and - longer on one count each -
    `MAERSK.B` (six characters before the dot), `ALIV.SDB` (three after it) and
    `BCE.PR.A` (two dots; `BCE.PR`, the text before its LAST dot, is not it
    either);
  - constructed ones (``DOTTED_TICKERS``) of up to sixteen characters: every
    number of characters before the dot from one to fifteen, every number
    after it from none to fourteen, two dots, and three;
  - generated ones (``dotted_tickers``) of seven shapes, none longer than
    sixteen characters and none with more than two dots.
And for the text before a dot typed in these ways: bare; and WITH the dotted
ticker's own exchange - its listing venue, and its route where it is routed
through SMART - at the accessor, at trader_service, through the SDK and the
order RPC, in dispatched commands and (on the venue it is held on) beside a
held position: `buy BA --exchange LSE` beside a stored or a held `BA.` is not
an order for BAE Systems. For the named ones, through the SDK also with the
listing venue and the dotted ticker's currency, and with its currency alone.
NOT shown: a ticker with a dot of more than sixteen characters, or with four
dots; one that also holds a space or another mark; one that is not a stock.
On the order path and for the SDK's memory of held positions the constructed
tickers are typed by every piece their dots cut them into and every beginning
and end, not by every inner part (the accessor, ``Universe.find_symbol`` and
`universe remove` are asked every part); and a stop, `close` and `protect` on
a held one by the texts before its dots only. And the rule itself is stated for a
dotted ticker - or a part of one that holds a dot - asked of the catalogue
WITH an exchange: asked bare, a text with a dot is `TICKER.EXCHANGE`, pinned
as today's behaviour, and the two NEW-WP-27 defects.
A part of a ticker WITHOUT a dot - a first word (`BRK` of `BRK B`), the text
before another mark, a beginning or an end - is typed with the ticker's own
exchange and currency too: through the SDK and the order RPC for eight named
examples (`buy BRK --exchange NYSE` beside a stored `BRK B`); and beside a
held position for those and, held on NYSE in USD, for every part of every
ticker of the near pool and every marked ticker and every beginning and end
of every long one. The sweeps of the pools through the SDK for a STORED
ticker type each part bare; with an exchange it is a draw there (the
generated order-path property).

An exchange names a row's route or its listing venue, never a venue the row is
merely VALID on: Apple, routed through SMART and listed on NASDAQ, is not
found on ARCA.

Stack: the real SDK, the real service methods and a real UniverseAccessor on a
temp DuckDB file; IB is scripted (``catalogue_harness``). The writers exercised
are production's: the trader's portfolio writer and its wipe at start-up,
``UniverseAccessor.insert / update / delete / update_from_csv_str``, and the
deploy-time registration.

``xfail(strict)`` tests assert the CORRECT behaviour and name the defect.
"""
from __future__ import annotations

import asyncio
import collections
import re
from types import SimpleNamespace

import pytest
from eventkit import Event
from hypothesis import event, given, settings, strategies as st
from ib_async import Contract, PortfolioItem

import trader.trading.trading_runtime as trading_runtime
from catalogue_harness import (
    AAPL_PUT, ALIV_SDB, AMD, BAE_SYSTEMS, BCE, BCE_PR_A, BEFORE_FIRST_OF_TWO, BEFORE_LAST_OF_TWO, BHP_ADR, BHP_ASX,
    BOEING, BT_GROUP, DOTTED, DOTTED_SIZES, DOTTED_TICKERS, ES_DEC, EURGBP, EURUSD, EVERY_PART, FIRST_WORD,
    KINDS_IN_EVERY_DRAW, LIBRARY, LONG_CLASS, LONG_PREFIX, LONG_ROOT, LONG_TICKERS, LONG_WORD, LONG_WORDS,
    LONGER_DOTTED, LONGEST_CONID, MAERSK_B, MARKED_TICKERS, MARKS, MAX_TICKER, NEAR_CONIDS, NEAR_TICKERS,
    NEAR_TYPES, NEAR_VENUES, ROGERS_B, ROGERS_NYSE, STM_MILAN, STM_PARIS, STM_PARIS_LINE_2, TOKYO_4391,
    MemoryStore, Service, after_the_dot, as_numbers, before_the_dot, before_the_last_dot, catalogue_config, cuts,
    definition, details, dot_pieces, dotted_cut, dotted_pool, dotted_tickers, every_part, first_word, idealpro,
    kinds_of_dotted_part, kinds_of_part, listed_exactly, listings, long_pool, marked_pool, near_changes,
    near_instruments, near_parts, near_pool, near_texts, proper_prefixes, proper_suffixes, quiet_logs, run_cli,
    sdk_for, sixteen_characters, stems, stored, stored_ids, venues_of,
)
from trader.common.reactivex import SuccessFail
from trader.data import universe as universe_module
from trader.data.data_access import SecurityDefinition
from trader.data.proposal_store import ProposalStore
from trader.data.universe import Universe, UniverseAccessor
from trader.trading.trading_runtime import Trader

AIG_SMART = dict(con_id=61319701, symbol='AIG', exchange='SMART', primary='NYSE', currency='USD',
                 valid='SMART,NYSE')
AIG_HOME = dict(con_id=61319701, symbol='AIG', exchange='NYSE', primary='NYSE', currency='USD',
                valid='SMART,NYSE')
AAPL = dict(con_id=265598, symbol='AAPL', exchange='SMART', primary='NASDAQ', currency='USD',
            valid='SMART,NASDAQ')
# Neighbours for the near misses. BH (Biglari Holdings) is a ticker of its own and a prefix of
# BHP; Royal Bank of Canada is listed in Toronto, which IB calls TSE - a prefix of TSEJ, Tokyo;
# `BRK B` is IB's spelling of a class share; `0700` is Tencent's ticker as Hong Kong writes it.
BH = dict(con_id=316162093, symbol='BH', exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE')
RY_TORONTO = dict(con_id=4458964, symbol='RY', exchange='SMART', primary='TSE', currency='CAD',
                  valid='SMART,TSE')
BRK_B = dict(con_id=72063691, symbol='BRK B', exchange='SMART', primary='NYSE', currency='USD',
             valid='SMART,NYSE')
TENCENT = dict(con_id=1101616, symbol='0700', exchange='SEHK', primary='SEHK', currency='HKD', valid='SEHK')
# The other class share: `BRK` is the first word of both tickers and the whole of neither.
BRK_A = dict(con_id=72063588, symbol='BRK A', exchange='SMART', primary='NYSE', currency='USD',
             valid='SMART,NYSE')
# Alphabet's two listings: GOOG is a ticker of its own and four of GOOGL's five characters.
GOOGL = dict(con_id=208813719, symbol='GOOGL', exchange='SMART', primary='NASDAQ', currency='USD',
             valid='SMART,NASDAQ')
GOOG = dict(con_id=208813720, symbol='GOOG', exchange='SMART', primary='NASDAQ', currency='USD',
            valid='SMART,NASDAQ')
# JPMorgan's common stock, and `JPM PRC` - IB's spelling of a preferred share of the same company:
# the first word of the one ticker is the whole of the other, and `JPM P` / `JPM PR` are five and
# six of its seven characters.
JPM = dict(con_id=1520593, symbol='JPM', exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE')
JPM_PRC = dict(con_id=344809106, symbol='JPM PRC', exchange='SMART', primary='NYSE', currency='USD',
               valid='SMART,NYSE')
# London tickers of fewer than three letters end in a dot at IB: `BA.` is BAE Systems, `BA` is Boeing;
# `BT.A` is BT Group; `RCI.B` is the class B share of Rogers in Toronto and `RCI` its New York listing.
# (BOEING, BAE_SYSTEMS, BT_GROUP, ROGERS_B and ROGERS_NYSE are the harness's: two test files ask them.)

# Apple as the catalogue stores a US stock - routed through SMART, listed on NASDAQ - with the venues IB
# says it is also VALID on: neither its route nor its listing venue.
AAPL_EVERYWHERE = dict(AAPL, valid='SMART,NASDAQ,ARCA,BATS')
# The venue copy IB lists for the same share on ARCA: routed there directly, listed on NASDAQ.
AAPL_ON_ARCA = dict(AAPL, exchange='ARCA', valid='SMART,NASDAQ,ARCA,BATS')

# Charles Schwab's common stock and two series of its preferred shares, as IB spells them: eight
# characters, of which seven are the same in both series. (The conIds are illustrative.)
SCHW = dict(con_id=13977, symbol='SCHW', exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE')
SCHW_PRD = dict(con_id=418893644, symbol='SCHW PRD', exchange='SMART', primary='NYSE', currency='USD',
                valid='SMART,NYSE')
SCHW_PRJ = dict(con_id=481390232, symbol='SCHW PRJ', exchange='SMART', primary='NYSE', currency='USD',
                valid='SMART,NYSE')

# One row per security type the order path trades, each with what makes it NOT a unit fixture:
# a non-US listing in another currency, an option and a future with multipliers, a currency
# pair whose quote currency is not USD.
ROWS_BY_TYPE = {
    'STK-US': AMD,
    'STK-ASX': BHP_ASX,
    'OPT': AAPL_PUT,
    'FUT': ES_DEC,
    'CASH': EURGBP,
}


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / 'catalogue.duckdb')


def accessor_for(db) -> UniverseAccessor:
    return UniverseAccessor(db, LIBRARY)


# ---------------------------------------------------------------------------
# One stored row per security type: conId and symbol name the same instrument
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('kind', sorted(ROWS_BY_TYPE))
def test_a_stored_row_answers_its_conid_and_its_symbol_with_the_same_instrument(db, kind):
    """Stored once, read by a NEW process. By conId: exactly the stored row, and IB is not asked
    - a stored conId never is. By symbol: the same row and, field for field, the same contract,
    one that carries the row's conId, symbol, security type, currency and multiplier.

    A stock, an option and a future are named by their ticker. A currency pair is named by
    BOTH its currencies (`EURGBP`): that spelling is never looked up in the catalogue - the
    question goes to IB for exactly that pair - and it is the same instrument. Whether IB is
    consulted about a TICKER the catalogue holds, and what a bare base currency means, are
    today's local-first rule: the two named pins of today's behaviour below."""
    row = definition(**ROWS_BY_TYPE[kind])
    accessor_for(db).insert('watch', row)
    accessor_for(db).insert('other', definition(**STM_MILAN))      # a second instrument beside it

    service = Service(accessor_for(db), ib=listings(*ROWS_BY_TYPE.values()))
    sdk = sdk_for(service)
    assert sdk.resolve(row.conId, sec_type=row.secType) == [row]
    by_conid = sdk._resolve_contract(row.conId, sec_type=row.secType)
    assert service.ib_requests == []                               # a stored conId is never asked of IB

    name = row.symbol + row.currency if kind == 'CASH' else row.symbol
    assert sdk.resolve(name, sec_type=row.secType) == [row]
    by_symbol = sdk._resolve_contract(name, sec_type=row.secType)
    assert by_conid == by_symbol                                   # every field of the contract
    assert (by_conid.conId, by_conid.symbol, by_conid.secType, by_conid.currency, by_conid.multiplier) == (
        row.conId, row.symbol, row.secType, row.currency, row.multiplier)
    assert type(by_conid.conId) is int and by_conid.conId > 0
    if kind == 'CASH':
        assert set(service.asked_of_ib()) == {('EUR', 'CASH', 'IDEALPRO', 'GBP')}


@pytest.mark.parametrize('kind', [kind for kind in sorted(ROWS_BY_TYPE) if kind != 'CASH'])
def test_today_a_ticker_the_catalogue_holds_is_answered_without_asking_ib(db, kind):
    """TODAY's local-first rule, pinned by name for a stock, an option and a future (resolve()'s
    documented lookup order; BUG-71 / owner decision 19 - a fix that learns whether IB lists
    another candidate for the ticker has to ask, and must revise this pin)."""
    row = definition(**ROWS_BY_TYPE[kind])
    accessor_for(db).insert('watch', row)
    service = Service(accessor_for(db), ib=listings(*ROWS_BY_TYPE.values()))
    sdk = sdk_for(service)
    assert sdk.resolve(row.symbol, sec_type=row.secType) == [row]
    assert sdk._resolve_contract(row.symbol, sec_type=row.secType).conId == row.conId
    assert service.ib_requests == []


def test_today_a_bare_base_currency_means_the_one_stored_pair_with_that_base(db):
    """TODAY, pinned by name (BUG-71; the statement it violates - what is held never changes
    which pair a text buys - is xfail(strict) in tests/test_forex_pair_resolution.py): with
    EUR.GBP the one stored EUR pair, the text `EUR` IS that pair - the catalogue answers before
    the pair rule, IB is not asked, and the command's own USD default is never applied."""
    row = definition(**EURGBP)
    accessor_for(db).insert('portfolio', row)
    service = Service(accessor_for(db), ib=idealpro)
    sdk = sdk_for(service)
    assert sdk.resolve('EUR', sec_type='CASH') == [row]
    contract = sdk._resolve_contract('EUR', sec_type='CASH')
    assert (contract.conId, contract.symbol, contract.currency) == (12087807, 'EUR', 'GBP')
    assert service.ib_requests == []


@pytest.mark.parametrize('kind', sorted(ROWS_BY_TYPE))
def test_a_contract_built_from_a_row_carries_all_seven_identity_fields(kind):
    """``to_contract`` (market-data and history subscriptions, the data service) keeps the
    security type, conId, symbol, currency, both venue fields and the multiplier."""
    row = definition(**ROWS_BY_TYPE[kind])
    for contract in (SecurityDefinition.to_contract(row), Universe.to_contract(row)):
        assert (contract.secType, contract.conId, contract.symbol, contract.currency, contract.exchange,
                contract.primaryExchange, contract.multiplier) == (
            row.secType, row.conId, row.symbol, row.currency, row.exchange, row.primaryExchange, row.multiplier)


def test_a_contract_passes_through_to_contract_unchanged_and_anything_else_is_refused():
    contract = Contract(conId=4036812, symbol='BHP', secType='STK', exchange='ASX', currency='AUD')
    assert Universe.to_contract(contract) is contract
    with pytest.raises(ValueError, match='unable to cast'):
        Universe.to_contract('BHP')


def test_a_definition_built_from_ib_details_keeps_what_routes_it(db):
    """IB's `validExchanges` is what lets a non-US listing go out through SMART; a row built
    from contract details keeps it, and the order contract is SMART with the listing venue."""
    row = definition(4036812, 'BHP', 'ASX', 'ASX', 'AUD', valid='ASX,SMART,CHIXAU')
    assert row.validExchanges == 'ASX,SMART,CHIXAU'
    sdk = sdk_for(Service(accessor_for(db), ib=lambda contract: [
        details(4036812, 'BHP', 'ASX', 'ASX', 'AUD', valid='ASX,SMART,CHIXAU')]))
    contract = sdk._resolve_contract('BHP')
    assert (contract.conId, contract.exchange, contract.primaryExchange) == (4036812, 'SMART', 'ASX')


def test_a_details_row_with_no_contract_has_no_identity():
    """IB can return details with no contract: the row says so (conId -1, blank fields) and
    never borrows an identity."""
    from ib_async import ContractDetails
    row = SecurityDefinition.from_contract_details(ContractDetails(contract=None, validExchanges='SMART'))
    assert (row.conId, row.symbol, row.secType, row.currency, row.exchange, row.primaryExchange,
            row.multiplier) == (-1, '', '', '', '', '', '')


# ---------------------------------------------------------------------------
# The accessor: which rows answer a question
# ---------------------------------------------------------------------------

def test_an_int_is_a_conid_and_text_is_a_ticker_even_when_the_text_is_a_number(db):
    accessor = accessor_for(db)
    accessor.update(Universe('us', [definition(**AMD)]))
    accessor.update(Universe('jp', [definition(**TOKYO_4391)]))
    assert accessor.resolve_symbol(4391) == [definition(**AMD)]
    assert accessor.resolve_symbol('4391') == [definition(**TOKYO_4391)]
    assert accessor.resolve_symbol('AMD') == [definition(**AMD)]
    assert accessor.resolve_symbol(128221987) == [definition(**TOKYO_4391)]
    assert accessor.resolve_symbol(4392) == [] and accessor.resolve_symbol('4392') == []
    # ... and stays exact once the answers above are remembered: a float that EQUALS a stored
    # conId (a number read back from a frame) is not that conId, cold or warm
    assert accessor.resolve_symbol(4391.0) == [] and accessor.resolve_symbol(128221987.0) == []
    assert accessor.resolve_symbol(4391) == [definition(**AMD)]


def test_a_ticker_question_is_answered_with_every_listing_and_first_only_with_the_first(db):
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BHP_ASX), definition(**BHP_ADR), definition(**AMD)]))
    assert accessor.resolve_symbol('BHP') == [definition(**BHP_ASX), definition(**BHP_ADR)]
    assert accessor.resolve_symbol('BHP', first_only=True) == [definition(**BHP_ASX)]
    # ... and the truncated answer never becomes what the next full question gets
    assert accessor.resolve_symbol('BHP') == [definition(**BHP_ASX), definition(**BHP_ADR)]


def test_the_exchange_hint_matches_the_route_or_the_listing_venue_exactly(db):
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**AIG_SMART), definition(**BHP_ASX), definition(**BHP_ADR)]))
    assert accessor.resolve_symbol('AIG', exchange='NYSE') == [definition(**AIG_SMART)]     # listing venue
    assert accessor.resolve_symbol('AIG', exchange='SMART') == [definition(**AIG_SMART)]    # route
    assert accessor.resolve_symbol('AIG', exchange='NASDAQ') == []
    assert accessor.resolve_symbol('BHP', exchange='ASX') == [definition(**BHP_ASX)]
    assert accessor.resolve_symbol('BHP', exchange='NYSE') == [definition(**BHP_ADR)]
    assert accessor.resolve_symbol(4036812, exchange='NYSE') == []


def test_today_the_catalogue_compares_the_exchange_hint_case_sensitively(db):
    """TODAY, pinned by name: `asx` finds nothing where `ASX` finds the listing. The catalogue
    compares the exchange hint exactly; the SDK's own listing predicate ignores case."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BHP_ASX), definition(**BHP_ADR)]))
    assert accessor.resolve_symbol('BHP', exchange='ASX') == [definition(**BHP_ASX)]
    assert accessor.resolve_symbol('BHP', exchange='asx') == []


def test_the_security_type_hint_is_exact_and_the_universe_hint_names_one_universe(db):
    accessor = accessor_for(db)
    accessor.update(Universe('stocks', [definition(**AAPL)]))
    accessor.update(Universe('derivs', [definition(**AAPL_PUT)]))
    assert accessor.resolve_symbol('AAPL', sec_type='STK') == [definition(**AAPL)]
    assert accessor.resolve_symbol('AAPL', sec_type='OPT') == [definition(**AAPL_PUT)]
    assert accessor.resolve_symbol('AAPL', sec_type='FUT') == []
    assert accessor.resolve_symbol(700010, sec_type='STK') == []
    assert accessor.resolve_symbol('AAPL', universe='derivs') == [definition(**AAPL_PUT)]
    assert accessor.resolve_symbol('AAPL', universe='stocks') == [definition(**AAPL)]
    assert accessor.resolve_symbol('AAPL', universe='nowhere') == []
    assert accessor.resolve_symbol(265598, universe='derivs') == []


def test_a_question_reaches_the_catalogue_with_its_exchange_and_its_security_type(db):
    """The same two filters where a command's hints travel - through the SDK and the service.
    What `--exchange` and `--sectype` say is what the catalogue is asked: with a hint dropped on
    the way, `BHP --exchange ASX` would be answered with the ADR as well, and a stock question
    with the option that shares its ticker."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BHP_ASX), definition(**BHP_ADR)]))
    accessor.update(Universe('derivs', [definition(**AAPL_PUT), definition(**AAPL)]))
    service = Service(accessor)
    sdk = sdk_for(service)
    assert sdk.resolve('BHP', exchange='ASX') == [definition(**BHP_ASX)]
    assert sdk.resolve('BHP', exchange='NYSE') == [definition(**BHP_ADR)]
    assert sdk.resolve('AAPL') == [definition(**AAPL)]                         # a stock, unless stated
    assert sdk.resolve('AAPL', sec_type='OPT') == [definition(**AAPL_PUT)]
    assert sdk.resolve(700010) == [] and sdk.resolve(700010, sec_type='OPT') == [definition(**AAPL_PUT)]
    assert sdk.resolve(4036812, exchange='NYSE') == []                         # ... and for a conId


def test_rows_for_a_ticker_come_back_stock_first_then_option_then_future_then_the_rest(db):
    """Stored warrant first and stock last; answered stock, option, future, then the types
    with no rank in stored order (a warrant and a currency pair here)."""
    warrant = definition(900001, 'AAPL', 'FWB', 'FWB', 'EUR', sec_type='WAR')
    pair = definition(900002, 'AAPL', 'IDEALPRO', '', 'USD', sec_type='CASH')
    future = definition(900003, 'AAPL', 'CME', '', 'USD', sec_type='FUT', multiplier='100')
    accessor = accessor_for(db)
    accessor.update(Universe('everything', [warrant, future, pair, definition(**AAPL_PUT), definition(**AAPL)]))
    assert [row.secType for row in accessor.resolve_symbol('AAPL')] == ['STK', 'OPT', 'FUT', 'WAR', 'CASH']
    assert accessor.resolve_symbol('AAPL', first_only=True) == [definition(**AAPL)]


def test_ticker_dot_exchange_means_that_ticker_on_that_exchange(db):
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BHP_ASX), definition(**BHP_ADR)]))
    assert accessor.resolve_symbol('BHP.ASX') == [definition(**BHP_ASX)]
    assert accessor.resolve_symbol('BHP.NYSE') == [definition(**BHP_ADR)]
    assert accessor.resolve_symbol('BHP.LSE') == []
    assert sorted(row.conId for row in accessor.resolve_symbol('BHP')) == [4721, 4036812]
    # through the SDK and the service, the same notation reaches the catalogue
    sdk = sdk_for(Service(accessor))
    assert sdk.resolve('BHP.ASX') == [definition(**BHP_ASX)]


def test_today_a_ticker_that_contains_a_dot_is_found_only_with_an_exchange_hint(db):
    """TODAY, pinned by name: `RCI.B` without a hint is read as ticker RCI on exchange B and
    finds nothing; the hint switches the dot notation off."""
    row = definition(7001, 'RCI.B', 'SMART', 'TSE', 'CAD')
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [row]))
    assert accessor.resolve_symbol('RCI.B') == []
    assert accessor.resolve_symbol('RCI.B', exchange='TSE') == [row]


@pytest.mark.xfail(strict=True, reason='NEW-WP-27-1: a text that ends in a dot and comes without an exchange is split '
                                       'into (the ticker without the dot, no exchange), so `BA.` - BAE Systems in '
                                       'London - is answered with the row of `BA`, Boeing, and `buy BA.` buys Boeing')
@pytest.mark.parametrize('stored', ['the ticker without the dot', 'both tickers'])
def test_a_ticker_that_ends_in_a_dot_is_never_the_ticker_without_the_dot(db, stored):
    """London tickers of fewer than three letters end in a dot at IB: `BA.` is BAE Systems and
    `BA` is Boeing. Boeing is in the catalogue - alone, or beside BAE Systems. Whatever `BA.`
    comes to - the BAE row, IB's answer, a refusal - it is never the row whose ticker is `BA`:
    not from the catalogue, not through the SDK, and an order typed as `BA.` never goes out
    for Boeing. (With an exchange stated the dot is part of the ticker, and it is found.)"""
    rows = [definition(**BOEING)] + ([definition(**BAE_SYSTEMS)] if stored == 'both tickers' else [])
    accessor = accessor_for(db)
    accessor.update(Universe('watch', rows))
    service = Service(accessor, ib=listings(BOEING, BAE_SYSTEMS))
    sdk = sdk_for(service)
    if stored == 'both tickers':
        assert accessor.resolve_symbol('BA.', exchange='LSE') == [definition(**BAE_SYSTEMS)]
    assert [row.symbol for row in accessor.resolve_symbol('BA.') if row.symbol != 'BA.'] == [], (
        '`BA.` was answered with the row of another ticker')
    assert [row.symbol for row in sdk.resolve('BA.') if row.symbol != 'BA.'] == []
    try:
        sdk.buy('BA.', quantity=140, market=True)
    except ValueError:
        pass                                                       # a refusal is not the harm
    assert BOEING['con_id'] not in service.sent_conids(), 'an order typed as `BA.` went out for Boeing'


# NEW-WP-27-2 / BUG-131, repaired: the text is refused by name (a ValueError, as before, that holds the text and
# says to state the exchange). It raised "too many values to unpack (expected 2)" out of the TICKER.EXCHANGE split.
# That the repair is the refusal and not a guess is tests/test_two_dot_symbol_text.py.
def test_a_text_with_two_dots_is_answered_or_refused_by_name_never_with_an_unpacking_error(db):
    """`BT.A` is BT Group in London, so `BT.A.LSE` is a ticker that holds a dot written in the
    `TICKER.EXCHANGE` notation. Whatever the catalogue makes of it - the BT.A row, no row, or a
    refusal that names the text - it is not an error about unpacking values, which says
    nothing about the text and is what the operator is shown."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BT_GROUP), definition(**BOEING)]))
    try:
        answer = accessor.resolve_symbol('BT.A.LSE')
    except ValueError as refusal:
        assert 'BT.A.LSE' in str(refusal), f'refused with: {refusal}'
    else:
        assert answer in ([], [definition(**BT_GROUP)])


def test_identical_rows_in_two_universes_are_one_answer_and_both_places(db):
    """The same definition stored in `portfolio` and in `downloads`: one row for a caller that
    wants the instrument, both (universe, row) pairs for one that wants to know where."""
    row = definition(**AIG_SMART)
    accessor = accessor_for(db)
    accessor.update(Universe('portfolio', [row]))
    accessor.update(Universe('downloads', [row]))
    assert accessor.resolve_symbol('AIG') == [row]
    assert accessor.resolve_symbol(61319701) == [row]
    assert accessor.resolve_universe_name('AIG') == [('portfolio', row), ('downloads', row)]
    assert [(u.name, d) for u, d in accessor.resolve_universe(61319701)] == [('portfolio', row), ('downloads', row)]
    assert accessor.resolve_universe_name(61319701, first_only=True) == [('portfolio', row)]
    assert accessor.resolve_universe_name('AIG', universe='downloads') == [('downloads', row)]
    assert accessor.resolve_universe_name('AIG', exchange='NASDAQ') == []
    assert accessor.resolve_universe_name('AIG', sec_type='OPT') == []


def test_one_instrument_stored_with_two_routes_is_one_listing_for_an_order(db):
    """AIG in `portfolio` (SMART) and `downloads` (the home-listing row): two stored rows, one
    conId. An order by ticker is for that one instrument - not 'ambiguous'."""
    accessor = accessor_for(db)
    accessor.update(Universe('portfolio', [definition(**AIG_SMART)]))
    accessor.update(Universe('downloads', [definition(**AIG_HOME)]))
    service = Service(accessor)
    sdk = sdk_for(service)
    assert [row.conId for row in sdk.resolve('AIG')] == [61319701, 61319701]
    assert sdk._resolve_contract('AIG').conId == 61319701
    sdk.sell('AIG', quantity=10, market=True)
    assert service.sent_conids() == [61319701]


def test_conflicting_multipliers_for_one_instrument_refuse_cold_and_warm(db):
    """Two rows of one conId that disagree on the multiplier (100 vs 10): the catalogue refuses
    to answer rather than size an order on either, on the first question and on every later one."""
    accessor = accessor_for(db)
    accessor.update(Universe('a', [definition(**AAPL_PUT)]))
    accessor.update(Universe('b', [definition(**dict(AAPL_PUT, multiplier='10'))]))
    for _ in range(2):
        with pytest.raises(ValueError, match='Conflicting multipliers for conId 700010'):
            accessor.resolve_symbol(700010)
        with pytest.raises(ValueError, match='Conflicting multipliers'):
            accessor.resolve_symbol('AAPL', first_only=True)
    # numerically equal spellings are not a conflict
    accessor.update(Universe('b', [definition(**dict(AAPL_PUT, multiplier='100.0'))]))
    assert [row.multiplier for row in accessor.resolve_symbol(700010)] == ['100', '100.0']


# ---------------------------------------------------------------------------
# NEAR MISSES at the accessor: every comparison is of whole values
# ---------------------------------------------------------------------------

def test_a_text_that_is_only_near_a_stored_ticker_finds_no_row(db):
    """BHP, AMD and the Tokyo ticker 4391 are stored. `BH` is Biglari Holdings and `HP` is
    Helmerich & Payne - a proper prefix and a proper suffix of BHP; `H` is its inner letter;
    `BHPX` and `XBHP` have one character more, `BHQ` one changed, `BPH` two swapped and `BP` one
    dropped. None of them IS BHP and none finds its row. The same for a piece, an extension and
    a changed digit of the number that is a ticker, and for an int that is one of those of a
    stored conId. Asked after the whole ticker and the whole conId have been answered and
    remembered, so no remembered answer becomes theirs."""
    accessor = accessor_for(db)
    sydney, amd, tokyo = definition(**BHP_ASX), definition(**AMD), definition(**TOKYO_4391)
    accessor.update(Universe('watch', [sydney, amd, tokyo]))
    assert accessor.resolve_symbol('BHP') == [sydney] and accessor.resolve_symbol('4391') == [tokyo]
    assert accessor.resolve_symbol(4391) == [amd] and accessor.resolve_symbol(4036812) == [sydney]
    for text in ('BH', 'HP', 'H', 'BHPX', 'XBHP', 'BHQ', 'BPH', 'BP', '439', '43910', '4381'):
        assert accessor.resolve_symbol(text) == [], f'the text {text!r} was answered with the row of another ticker'
    for number in (439, 43910, 4381, 4319, 403681, 40368127):
        assert accessor.resolve_symbol(number) == [], f'the int {number} was answered with the row of another conId'
    assert accessor.resolve_symbol('BHP') == [sydney] and accessor.resolve_symbol(4391) == [amd]


@pytest.mark.parametrize('beside', ['alone', 'beside BRK A'])
def test_the_first_word_of_a_two_word_ticker_finds_no_row(db, beside):
    """`BRK B` is IB's spelling of the class B share and `BRK A` of the class A. `BRK` is the
    first word of both tickers and the whole of neither - and, unlike `BRKB`, it does not even
    say which class is meant. With BRK B stored - alone, and beside BRK A - `BRK` finds no row:
    not the one class share there is, and not both. Nor does the word with the space after it
    (`BRK `, four of the five characters), the last word (`B`; `A` is Agilent, another
    company) or another piece of the ticker - bare, with the security type, on the exchange
    the shares are listed on, or within the universe that holds them. Asked after the whole
    tickers have been answered and remembered; each whole ticker still finds its own row, and
    only that."""
    accessor = accessor_for(db)
    class_a, class_b, sydney = definition(**BRK_A), definition(**BRK_B), definition(**BHP_ASX)
    accessor.update(Universe('watch', [class_b, sydney] if beside == 'alone' else [class_a, class_b, sydney]))
    assert accessor.resolve_symbol('BRK B') == [class_b]
    assert accessor.resolve_symbol('BRK A') == ([] if beside == 'alone' else [class_a])
    for text in ('BRK', 'BRK ', 'B', 'A', 'BR', 'RK B', 'K B'):
        for hints in ({}, {'sec_type': 'STK'}, {'exchange': 'NYSE'}, {'exchange': 'SMART'}, {'universe': 'watch'},
                      {'first_only': True}):
            assert accessor.resolve_symbol(text, **hints) == [], (
                f'{text!r} {hints} was answered with the row of a class share')
    assert accessor.resolve_symbol('BRK B') == [class_b]
    assert accessor.resolve_symbol('BRK B', first_only=True) == [class_b]
    assert accessor.resolve_symbol('BRK A') == ([] if beside == 'alone' else [class_a])


def test_a_first_word_that_is_another_instrument_finds_that_instrument_or_nothing(db):
    """JPM is JPMorgan's common stock and `JPM PRC` a preferred share of the same company: the
    first word of the one ticker is the whole of the other.
      - Only the preferred stored: `JPM` finds no row, nor do `JPM P` and `JPM PR` - five and
        six of the ticker's seven characters - or its last word `PRC`.
      - Only the common stock stored: `JPM PRC` finds no row - a stored ticker that is the
        first word of the text is not the text - nor does `JP`.
      - Both stored, in either order: each text finds its own row and only that, also when
        only the first row is wanted."""
    accessor = accessor_for(db)
    common, preferred, amd = definition(**JPM), definition(**JPM_PRC), definition(**AMD)
    accessor.update(Universe('watch', [preferred, amd]))
    assert accessor.resolve_symbol('JPM PRC') == [preferred]
    for text in ('JPM', 'JPM P', 'JPM PR', 'PRC', 'PM PRC'):
        assert accessor.resolve_symbol(text) == [], f'{text!r} was answered with the row of the preferred share'
        assert accessor.resolve_symbol(text, exchange='NYSE', sec_type='STK') == [], text
    accessor.update(Universe('watch', [common, amd]))
    assert accessor.resolve_symbol('JPM') == [common]
    for text in ('JPM PRC', 'JPM P', 'JP', 'PM'):
        assert accessor.resolve_symbol(text) == [], f'{text!r} was answered with the row of the common stock'
    for rows in ([common, preferred, amd], [preferred, common, amd]):
        accessor.update(Universe('watch', rows))
        assert accessor.resolve_symbol('JPM') == [common] and accessor.resolve_symbol('JPM PRC') == [preferred]
        assert accessor.resolve_symbol('JPM', first_only=True) == [common]
        assert accessor.resolve_symbol('JPM PRC', first_only=True) == [preferred]
        assert accessor.resolve_symbol('JPM P') == [] and accessor.resolve_symbol('JPM PR') == []


def test_a_part_of_four_or_more_characters_finds_no_row(db):
    """However long a part is, it is not the ticker - four of five characters here; seven of
    eight in the next test; and up to fifteen of SIXTEEN, the longest shown anywhere, in the
    LONG TICKERS section. GOOGL and GOOG are two listings of one company, and four of GOOGL's
    five characters are the whole of GOOG.
      - GOOGL stored and GOOG not: `GOOG` finds no row; nor do `OOGL`, its last four
        characters, or `GOO`.
      - GOOG stored and GOOGL not: `GOOGL` finds no row.
      - Both stored, in either order: each finds its own row and only that.
    The same for a conId: 1282219 and 12822198 are the first seven and eight of the nine
    digits of the stored conId 128221987, 2822198 seven from inside it and 28221987 its last
    eight - no row, by int; and none as a ticker either."""
    accessor = accessor_for(db)
    googl, goog, tokyo = definition(**GOOGL), definition(**GOOG), definition(**TOKYO_4391)
    accessor.update(Universe('watch', [googl, tokyo]))
    assert accessor.resolve_symbol('GOOGL') == [googl] and accessor.resolve_symbol(128221987) == [tokyo]
    for text in ('GOOG', 'OOGL', 'GOO'):
        for hints in ({}, {'sec_type': 'STK'}, {'exchange': 'NASDAQ'}, {'universe': 'watch'}):
            assert accessor.resolve_symbol(text, **hints) == [], f'{text!r} {hints} was answered with the GOOGL row'
    for number in (1282219, 12822198, 2822198, 28221987):
        assert accessor.resolve_symbol(number) == [], f'the int {number} was answered with the row of conId 128221987'
        assert accessor.resolve_symbol(str(number)) == [], number
    assert accessor.resolve_symbol('GOOGL') == [googl] and accessor.resolve_symbol(128221987) == [tokyo]
    accessor.update(Universe('watch', [goog, tokyo]))
    assert accessor.resolve_symbol('GOOG') == [goog] and accessor.resolve_symbol('GOOGL') == []
    for rows in ([goog, googl, tokyo], [googl, goog, tokyo]):
        accessor.update(Universe('watch', rows))
        assert accessor.resolve_symbol('GOOG') == [goog] and accessor.resolve_symbol('GOOGL') == [googl]
        assert accessor.resolve_symbol('GOOG', first_only=True) == [goog]
        assert accessor.resolve_symbol('GOOGL', first_only=True) == [googl]


def test_seven_of_the_eight_characters_of_a_ticker_find_no_row(db):
    """One character past the pool, whose longest ticker has seven. `SCHW PRD` is a preferred
    share of Charles Schwab as IB spells it - eight characters; `SCHW` is the common stock, and
    `SCHW PRJ` another series of the preferred, which has seven of the eight in common.
      - Only `SCHW PRD` stored: `SCHW PR`, seven of its eight characters, finds no row. Nor do
        its last seven (`CHW PRD`), six from inside it, its first word `SCHW`, its last word,
        the other series one character away, or the eight and one more - bare, as a stock, on
        the exchange it is listed on, on its route, within its universe, and for the first row
        only. (EVERY proper part of it is asked in the LONG TICKERS section.)
      - Only the common stock stored: `SCHW PRD` and `SCHW PR` find no row.
      - All three stored, in either order: each finds its own row and only that - the two
        series, which differ in their last character, included."""
    accessor = accessor_for(db)
    common, series_d, series_j, amd = (definition(**row) for row in (SCHW, SCHW_PRD, SCHW_PRJ, AMD))
    accessor.update(Universe('watch', [series_d, amd]))
    assert accessor.resolve_symbol('SCHW PRD') == [series_d] and len('SCHW PRD') == 8
    assert {'SCHW PR', 'CHW PRD', 'CHW PR', 'SCHW', 'PRD'} <= set(near_parts('SCHW PRD'))
    for text in ('SCHW PR', 'CHW PRD', 'CHW PR', 'SCHW', 'PRD', 'SCHW PRJ', 'SCHW PRDX'):
        for hints in ({}, {'sec_type': 'STK'}, {'exchange': 'NYSE'}, {'exchange': 'SMART'}, {'universe': 'watch'},
                      {'first_only': True}):
            answer = accessor.resolve_symbol(text, **hints)
            assert answer == [], (f'{text!r} {hints} was answered with the row of `SCHW PRD`: '
                                  f'{[(found.conId, found.symbol) for found in answer]}')
    assert accessor.resolve_symbol('SCHW PRD') == [series_d]
    accessor.update(Universe('watch', [common, amd]))
    assert accessor.resolve_symbol('SCHW') == [common]
    assert accessor.resolve_symbol('SCHW PRD') == [] and accessor.resolve_symbol('SCHW PR') == []
    for rows in ([common, series_d, series_j, amd], [series_j, series_d, common, amd]):
        accessor.update(Universe('watch', rows))
        for row in (common, series_d, series_j):
            assert accessor.resolve_symbol(row.symbol) == [row], row.symbol
            assert accessor.resolve_symbol(row.symbol, first_only=True) == [row], row.symbol
            assert accessor.resolve_symbol(row.symbol, exchange='NYSE', sec_type='STK') == [row], row.symbol
        assert accessor.resolve_symbol('SCHW PR') == [] and accessor.resolve_symbol('SCHW P') == []


def test_a_part_of_a_ticker_finds_no_row_whatever_is_stated_with_it(db):
    """A hint narrows a question; none widens what its text names. An option on AAPL, the
    December ES future and the Sydney listing of BHP are stored. With the hint that IS the
    row's - its security type, its exchange, the universe that holds it, or all three - the
    whole ticker finds the row, and EVERY proper part of the ticker finds nothing: `AAP` as an
    option, `E` as a future on CME, `BH` on ASX or in `watch`."""
    accessor = accessor_for(db)
    put, future, sydney = definition(**AAPL_PUT), definition(**ES_DEC), definition(**BHP_ASX)
    accessor.update(Universe('watch', [put, future, sydney]))
    for row, hints in ((put, {'sec_type': 'OPT'}), (put, {'exchange': 'SMART'}), (future, {'sec_type': 'FUT'}),
                       (future, {'exchange': 'CME', 'sec_type': 'FUT', 'universe': 'watch'}),
                       (sydney, {'exchange': 'ASX'}), (sydney, {'universe': 'watch'}),
                       (sydney, {'exchange': 'ASX', 'sec_type': 'STK', 'universe': 'watch'})):
        assert accessor.resolve_symbol(row.symbol, **hints) == [row]
        for part in near_parts(row.symbol):
            assert accessor.resolve_symbol(part, **hints) == [], (
                f'{part!r}, a part of {row.symbol!r}, {hints} was answered with a row')
        assert accessor.resolve_symbol(row.symbol, **hints) == [row]


# The first word over again, with a DOT where the space is: `BA.`, `BT.A`, `RCI.B`.

def test_the_text_before_the_dot_of_a_stored_ticker_finds_no_row(db):
    """IB writes a London ticker of fewer than three letters with a dot after it and a class share
    with the class after one: `BA.` is BAE Systems, `BT.A` BT Group, `RCI.B` the class B share of
    Rogers in Toronto. The text BEFORE the dot is another instrument or none - `BA` is Boeing,
    `RCI` is Rogers' New York listing, `BT` nothing - and with the three dotted tickers stored it
    finds no row. Nor does the text after the dot (`A`, `B`).

    Each ticker is first answered whole on its exchange, and so remembered. Then the text before
    its dot and the text after it are asked two ways:
      - bare, as a stock, within the universe and for the first row only;
      - with the row's route or its listing venue stated - alone, and with the security type and
        the universe for the first row only. A stated exchange switches the `TICKER.EXCHANGE`
        reading off, so there the parts that keep the dot are asked as tickers too: `BT.`, `.A`,
        `T.A`, `RCI.`, `A.`.
    The whole ticker on its exchange still finds its own row, and only that. (EVERY proper part
    of each ticker, under every hint, is the sweep below.)"""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**AMD)] + [definition(**spec) for spec in DOTTED]))
    for spec, with_the_dot in zip(DOTTED, (['A.'], ['BT.', '.A', 'T.A'], ['RCI.', '.B', 'CI.B'])):
        row, ticker, venues = definition(**spec), spec['symbol'], venues_of(spec)
        for venue in venues:
            assert accessor.resolve_symbol(ticker, exchange=venue) == [row]          # answered, and remembered
        with_its_exchange = [{'exchange': venue} for venue in venues] + [
            {'exchange': venues[-1], 'sec_type': 'STK', 'universe': 'watch', 'first_only': True}]
        bare = [{}, {'sec_type': 'STK'}, {'universe': 'watch'}, {'first_only': True}]
        dot_free = [part for part in (before_the_dot(ticker), after_the_dot(ticker)) if part]
        assert set(dot_free + with_the_dot) <= set(near_parts(ticker))
        for part, every_hint in [(part, bare + with_its_exchange) for part in dot_free] + [
                (part, with_its_exchange) for part in with_the_dot]:
            for hints in every_hint:
                answer = accessor.resolve_symbol(part, **hints)
                assert answer == [], (f'{part!r} {hints}, a part of the stored {ticker!r}, was answered with '
                                      f'{[(found.conId, found.symbol) for found in answer]}')
        for venue in venues:
            assert accessor.resolve_symbol(ticker, exchange=venue) == [row]
            assert accessor.resolve_symbol(ticker, exchange=venue, first_only=True) == [row]


def test_the_dotted_pool_holds_a_dot_at_the_end_and_a_dot_inside():
    """What the dot examples and sweeps can ask is decided by their pool, so its shape is pinned:
    a ticker with the dot at its end and tickers with a dot inside, one routed directly and one
    through SMART; for each the text before the dot is a part that is asked; and for two of
    them that text is the WHOLE ticker of another instrument the harness has."""
    assert [spec['symbol'] for spec in DOTTED] == ['BA.', 'BT.A', 'RCI.B']
    assert [before_the_dot(spec['symbol']) for spec in DOTTED] == ['BA', 'BT', 'RCI']
    assert [after_the_dot(spec['symbol']) for spec in DOTTED] == [None, 'A', 'B']
    assert (before_the_dot('BHP'), after_the_dot('BHP')) == (None, None)
    assert (BOEING['symbol'], ROGERS_NYSE['symbol']) == ('BA', 'RCI')
    for spec in DOTTED:
        assert before_the_dot(spec['symbol']) in near_parts(spec['symbol'])
    assert [venues_of(spec) for spec in DOTTED] == [['LSE'], ['LSE'], ['SMART', 'TSE']]
    assert venues_of(dict(exchange='SEHK', primary='')) == ['SEHK']
    assert len({spec['con_id'] for spec in (*DOTTED, BOEING, ROGERS_NYSE)}) == 5


@pytest.mark.parametrize('layout', ['each alone', 'all three'])
def test_no_part_of_a_ticker_with_a_dot_names_its_row(db, layout):
    """The sweep: EVERY proper part of `BA.`, `BT.A` and `RCI.B` - each stored alone beside a
    bystander, and all three together - under every hint, and nothing drawn.
      - With the row's route or its listing venue stated (alone; with the security type and the
        universe; for the first row only) every part is asked as a ticker, the dot and all, and
        finds no row.
      - Bare, as a stock, within the universe and for the first row only, every part that has
        no dot in it finds no row. (A bare text WITH a dot is `TICKER.EXCHANGE`, which other
        tests pin.)
      - ``Universe.find_symbol``, which compares the whole text and has no `TICKER.EXCHANGE`
        reading, finds nothing for any part.
    The whole ticker is asked on its exchange first, so it is remembered when its parts come,
    and last. The store is in memory (``MemoryStore``); the accessor is production's."""
    accessor = accessor_for(db)
    amd = definition(**AMD)
    asked = collections.Counter()
    for specs in ([[spec] for spec in DOTTED] if layout == 'each alone' else [list(DOTTED)]):
        rows = [amd] + [definition(**spec) for spec in specs]
        accessor.library = MemoryStore({'watch': rows})
        accessor.invalidate_resolver_cache()
        universe = Universe('watch', rows)
        for spec in specs:
            row, ticker, venues = definition(**spec), spec['symbol'], venues_of(spec)
            for venue in venues:
                assert accessor.resolve_symbol(ticker, exchange=venue) == [row]      # answered, and remembered
            assert universe.find_symbol(ticker) == row
            for part in near_parts(ticker):
                with_its_exchange = [{'exchange': venue} for venue in venues] + [
                    {'exchange': venues[-1], 'sec_type': 'STK', 'universe': 'watch'},
                    {'exchange': venues[0], 'first_only': True}]
                bare = [{}, {'sec_type': 'STK'}, {'universe': 'watch'}, {'first_only': True}] if '.' not in part else []
                for hints in with_its_exchange + bare:
                    answer = accessor.resolve_symbol(part, **hints)
                    assert answer == [], (f'{part!r} {hints}, a part of the stored {ticker!r}, was answered with '
                                          f'{[(found.conId, found.symbol) for found in answer]}')
                found = universe.find_symbol(part)
                assert found is None, f'{part!r}, a part of the held {ticker!r}, found {(found.conId, found.symbol)}'
                asked['with its exchange'] += 1
                asked['bare'] += bool(bare)
                asked['before the dot'] += part == before_the_dot(ticker)
                asked['after the dot'] += part == after_the_dot(ticker)
            for venue in venues:
                assert accessor.resolve_symbol(ticker, exchange=venue) == [row]
                assert accessor.resolve_symbol(ticker, exchange=venue, first_only=True) == [row]
    # `BA`, `BT` and `RCI`; `A` and `B` (nothing follows the dot of `BA.`); 5 + 9 + 14 parts, 14 of them dot-free
    assert (asked['before the dot'], asked['after the dot']) == (3, 2), asked
    assert (asked['with its exchange'], asked['bare']) == (28, 14), asked


def test_no_part_of_a_ticker_with_any_other_mark_in_it_names_its_row(db):
    """A space and a dot are the marks IB's stock tickers carry; nothing gives any OTHER mark a
    meaning either. For a hyphen, an ampersand, a slash, a plus sign and an underscore: a ticker
    with the mark inside it (`BF-B`, as other sources write IB's `BF B`) and one with the mark at
    its end (`BF-`), each stored alone beside a bystander. EVERY proper part of it - the text
    before the mark first of all, the text after it, the mark itself - finds no row in the
    catalogue, bare and under every hint, and nothing in ``Universe.find_symbol``; the whole
    ticker, asked first and last, finds its row. Nothing is drawn; the tickers are constructed
    and the store is in memory."""
    accessor = accessor_for(db)
    amd = definition(**AMD)
    asked = collections.Counter()
    for spec in marked_pool():
        row, ticker = definition(**spec), spec['symbol']
        accessor.library = MemoryStore({'watch': [amd, row]})
        accessor.invalidate_resolver_cache()
        universe = Universe('watch', [amd, row])
        assert accessor.resolve_symbol(ticker) == [row] and universe.find_symbol(ticker) == row
        for part in near_parts(ticker):
            for hints in ({}, {'sec_type': 'STK'}, {'exchange': 'SMART'}, {'exchange': 'NYSE'}, {'universe': 'watch'},
                          {'first_only': True}):
                answer = accessor.resolve_symbol(part, **hints)
                assert answer == [], (f'{part!r} {hints}, a part of the stored {ticker!r}, was answered with '
                                      f'{[(found.conId, found.symbol) for found in answer]}')
            found = universe.find_symbol(part)
            assert found is None, f'{part!r}, a part of the held {ticker!r}, found {(found.conId, found.symbol)}'
            asked['a part'] += 1
            asked['before the mark'] += part == 'BF'
        assert accessor.resolve_symbol(ticker) == [row] and accessor.resolve_symbol(ticker, first_only=True) == [row]
    assert asked['before the mark'] == len(MARKED_TICKERS) == 2 * len(MARKS) == 10 and asked['a part'] >= 60, asked


def test_a_ticker_and_the_same_text_with_a_dot_are_two_tickers_whichever_is_stored(db):
    """`BA` is Boeing and `BA.` BAE Systems; `RCI` is Rogers in New York and `RCI.B` its class B
    share in Toronto.
      - Only the dot-free ticker stored: the text WITH the dot finds no row on any exchange either
        of the two answers on - `BA.` on NYSE or on SMART, where Boeing is; `BA.` on LSE; `RCI.B`
        on NYSE, on SMART or on TSE. A stored ticker that is the text before the dot is not the
        text. (Asked bare, `BA.` is the defect NEW-WP-27-1 names and `RCI.B` reads as RCI on an
        exchange called B; both are pinned elsewhere.)
      - Both stored, in either order: each text finds its own row and only that - the dot-free one
        bare, for the first row only and on each of its exchanges; the dotted one on each of its
        own - and neither is found on an exchange only the other answers on: `BA` is not on LSE,
        `BA.` not on NYSE; `RCI` is not on TSE, `RCI.B` not on NYSE."""
    accessor = accessor_for(db)
    amd = definition(**AMD)
    for plain_spec, dotted_spec in ((BOEING, BAE_SYSTEMS), (ROGERS_NYSE, ROGERS_B)):
        plain, dotted = definition(**plain_spec), definition(**dotted_spec)
        text, with_dot = plain.symbol, dotted.symbol
        assert text == before_the_dot(with_dot)
        of_the_plain, of_the_dotted = venues_of(plain_spec), venues_of(dotted_spec)
        accessor.update(Universe('watch', [plain, amd]))
        assert accessor.resolve_symbol(text) == [plain]
        for venue in dict.fromkeys(of_the_plain + of_the_dotted):
            answer = accessor.resolve_symbol(with_dot, exchange=venue)
            assert answer == [], (f'{with_dot!r} on {venue} was answered with the row of {text!r}: '
                                  f'{[(found.conId, found.symbol) for found in answer]}')
            assert accessor.resolve_symbol(with_dot, exchange=venue, sec_type='STK', universe='watch') == []
        for rows in ([plain, dotted, amd], [dotted, plain, amd]):
            accessor.update(Universe('watch', rows))
            questions = [(text, {}, [plain]), (text, {'first_only': True}, [plain])]
            questions += [(text, {'exchange': venue}, [plain]) for venue in of_the_plain]
            questions += [(with_dot, {'exchange': venue}, [dotted]) for venue in of_the_dotted]
            questions += [(with_dot, {'exchange': venue, 'first_only': True}, [dotted]) for venue in of_the_dotted]
            questions += [(text, {'exchange': venue}, [])                    # `BA` on LSE; `RCI` on TSE
                          for venue in of_the_dotted if venue not in of_the_plain]
            questions += [(with_dot, {'exchange': venue}, [])                # `BA.` on SMART and NYSE; `RCI.B` on NYSE
                          for venue in of_the_plain if venue not in of_the_dotted]
            for question, hints, expected in questions:
                answer = accessor.resolve_symbol(question, **hints)
                assert answer == expected, (
                    f'{question!r} {hints}, with {[row.symbol for row in rows]} stored, was answered with '
                    f'{[(found.conId, found.symbol) for found in answer]}')


def test_today_a_ticker_with_a_dot_is_compared_as_written_too(db):
    """TODAY, pinned by name beside the pin of `BRKB` below: the spellings other sources use for
    the class share IB writes `RCI.B` - with a hyphen, a space or a slash where the dot is, with
    nothing there, in another case - find nothing where `RCI.B` on its exchange finds the share,
    and so for `BT.A`. Reading one of them as the stored spelling is a convenience the owner may
    add; this pin is then the one to revise. One respelling is NOT in this pin, because it names
    another instrument: the ticker with its dot left off is the text before the dot when the dot
    comes last, and `BA` for `BA.` is Boeing. That one is the rule, above."""
    accessor = accessor_for(db)
    rogers_b, bt = definition(**ROGERS_B), definition(**BT_GROUP)
    accessor.update(Universe('watch', [rogers_b, bt, definition(**AMD)]))
    assert accessor.resolve_symbol('RCI.B', exchange='TSE') == [rogers_b]
    assert accessor.resolve_symbol('BT.A', exchange='LSE') == [bt]
    for text in ('RCI-B', 'RCI B', 'RCI/B', 'RCIB', 'rci.b', 'Rci.B'):
        for hints in ({}, {'exchange': 'TSE'}, {'exchange': 'SMART'}):
            if '.' not in text or hints:                           # bare, a text with a dot is TICKER.EXCHANGE
                assert accessor.resolve_symbol(text, **hints) == [], (text, hints)
    for text in ('BT-A', 'BT A', 'BTA', 'bt.a'):
        for hints in ({}, {'exchange': 'LSE'}):
            if '.' not in text or hints:
                assert accessor.resolve_symbol(text, **hints) == [], (text, hints)


# ... and a ticker with a dot of ANY size. `BA.`, `BT.A` and `RCI.B` have at most three characters before the
# dot, one after it, and one dot; `MAERSK.B` has six before it, `ALIV.SDB` three after it, `BCE.PR.A` two dots.

def test_the_longer_dotted_tickers_are_longer_before_the_dot_after_it_and_in_dots():
    """What the examples and sweeps of this part can ask is decided by what they store, so its shape is
    pinned. (Once, every dotted ticker any test stored, held or generated had at most four characters before
    its dot, at most two after it, and one dot: a lookup that takes the text before the dot for the ticker
    only past one of those sizes passed everything.)
      - The three named tickers are larger on one count each - SIX characters before the dot, THREE after it,
        TWO dots - and of the one with two dots the text before its LAST dot is a part that is asked, as well
        as the text before its first.
      - The constructed ones (``DOTTED_TICKERS``) have a root of EVERY length from one character to fifteen,
        every number of characters after the dot from none to fourteen, four that are long on both sides of
        the dot, two dots and three; none is longer than ``MAX_TICKER``, and ten have exactly that many
        characters."""
    def size(ticker):
        return len(before_the_dot(ticker)), len(ticker.split('.', 1)[1]), ticker.count('.')

    assert [spec['symbol'] for spec in LONGER_DOTTED] == ['MAERSK.B', 'ALIV.SDB', 'BCE.PR.A']
    assert [size(spec['symbol']) for spec in DOTTED] == [(2, 0, 1), (2, 1, 1), (3, 1, 1)]       # where those stop
    assert [size(spec['symbol']) for spec in LONGER_DOTTED] == [(6, 1, 1), (4, 3, 1), (3, 4, 2)]
    assert [before_the_dot(spec['symbol']) for spec in LONGER_DOTTED] == ['MAERSK', 'ALIV', 'BCE']
    assert [after_the_dot(spec['symbol']) for spec in LONGER_DOTTED] == ['B', 'SDB', 'A']
    assert [before_the_last_dot(spec['symbol']) for spec in LONGER_DOTTED] == [None, None, 'BCE.PR']
    assert [stems(spec['symbol']) for spec in LONGER_DOTTED] == [['MAERSK'], ['ALIV'], ['BCE', 'BCE.PR']]
    assert [venues_of(spec) for spec in LONGER_DOTTED] == [['CSE'], ['SFB'], ['SMART', 'TSE']]
    assert BCE['symbol'] == before_the_dot(BCE_PR_A['symbol']) == 'BCE' and venues_of(BCE) == ['SMART', 'NYSE']
    assert len({spec['con_id'] for spec in (*DOTTED, *LONGER_DOTTED, BCE, BOEING, ROGERS_NYSE, AMD)}) == 10
    # the helpers that name and count the parts
    assert dot_pieces('BCE.PR.A') == ['A', 'BCE', 'BCE.PR', 'PR', 'PR.A'] and dot_pieces('BT.A') == ['A', 'BT']
    assert dot_pieces('BA.') == ['BA'] and dot_pieces('BHP') == [] == stems('BHP') and stems('BA.') == ['BA']
    assert before_the_last_dot('RCI.B') is None and before_the_last_dot('BHP') is None
    for ticker in [spec['symbol'] for spec in (*DOTTED, *LONGER_DOTTED)] + list(DOTTED_TICKERS):
        assert set(dot_pieces(ticker)) <= set(near_parts(ticker)) and set(stems(ticker)) <= set(dot_pieces(ticker))
        assert stems(ticker)[0] == before_the_dot(ticker)
    assert kinds_of_dotted_part('MAERSK', 'MAERSK.B') == [LONG_ROOT]
    assert kinds_of_dotted_part('ALIV', 'ALIV.SDB') == [LONG_CLASS]
    assert kinds_of_dotted_part('BCE', 'BCE.PR.A') == [BEFORE_FIRST_OF_TWO]
    assert kinds_of_dotted_part('BCE.PR', 'BCE.PR.A') == [BEFORE_LAST_OF_TWO]
    assert kinds_of_dotted_part('BA', 'BA.') == kinds_of_dotted_part('RCI', 'RCI.B') == []     # the earlier shapes
    assert kinds_of_dotted_part('B', 'MAERSK.B') == kinds_of_dotted_part('PR', 'BCE.PR.A') == []
    assert kinds_of_dotted_part('ABCDE', 'ABCDE.FGH') == [LONG_ROOT, LONG_CLASS]
    # the constructed tickers: every size up to sixteen characters
    assert dotted_cut('ABCDEF', 3, 2, 1) == 'ABC.DE.F' and dotted_cut('ABCDEF', 3, 0) == 'ABC.'
    one_dot = [ticker for ticker in DOTTED_TICKERS if ticker.count('.') == 1]
    assert {size(ticker)[0] for ticker in one_dot} == set(range(1, 16))            # one character ... fifteen
    assert {size(ticker)[1] for ticker in one_dot} == set(range(0, 15))            # none after the dot ... fourteen
    assert collections.Counter(ticker.count('.') for ticker in DOTTED_TICKERS) == {1: 33, 2: 6, 3: 2}
    assert [size(ticker)[:2] for ticker in one_dot if size(ticker)[0] >= 5 and size(ticker)[1] >= 3] == [
        (5, 3), (8, 7), (12, 3), (5, 10)]                                          # long on both sides of the dot
    assert {'A.B', 'AB.', 'ABCDEFGHJKLMNPQ.', 'A.BCDEFGHJKLMNPQ', 'ABC.DE.F', 'ABC.DE.', 'ABC.DE.F.G'} <= set(
        DOTTED_TICKERS)
    assert max(len(ticker) for ticker in DOTTED_TICKERS) == MAX_TICKER
    assert sum(len(ticker) == MAX_TICKER for ticker in DOTTED_TICKERS) == 10
    assert len(set(DOTTED_TICKERS)) == len(DOTTED_TICKERS) == len(DOTTED_SIZES) == 41
    pool = dotted_pool()
    assert [spec['symbol'] for spec in pool] == list(DOTTED_TICKERS)
    assert len({spec['con_id'] for spec in pool}) == len(pool)
    assert {tuple(venues_of(spec)) for spec in pool} == {('LSE',), ('SMART', 'TSE'), ('SMART', 'NYSE'), ('SEHK',)}
    near_the_pool = {part for ticker in DOTTED_TICKERS for part in near_parts(ticker)}
    assert not {POOL_BYSTANDER['symbol'], AMD['symbol']} & near_the_pool


def test_the_text_before_a_dot_of_a_longer_stored_ticker_finds_no_row(db):
    """`MAERSK.B` has six characters before its dot, `ALIV.SDB` three after it and `BCE.PR.A` two dots - sizes
    none of `BA.`, `BT.A` and `RCI.B` has. The rule does not change with the size: the text before the dot is
    another instrument or none. `BCE` is the New York listing of the company whose preferred share `BCE.PR.A`
    is; `MAERSK` and `ALIV` are nothing here. With the three stored, none of those texts finds a row - and
    neither does the text before the LAST dot of the ticker that has two (`BCE.PR`), the piece between its
    dots (`PR`), or what follows a dot (`B`, `SDB`, `PR.A`, `A`).

    Each ticker is first answered whole on its exchange, and so remembered - with the exchange stated: bare, a
    text with a dot is `TICKER.EXCHANGE`, and one with two dots is the defect NEW-WP-27-2 names. Then every
    piece its dots cut it into is asked:
      - with the row's route or its listing venue stated - alone, and with the security type and the universe
        for the first row only. A stated exchange switches the `TICKER.EXCHANGE` reading off, so there the
        pieces that hold a dot are asked as tickers too, and so are the texts that keep a dot at one end:
        `BCE.PR`, `PR.A`, `MAERSK.`, `.SDB`, `BCE.PR.`, `.PR.A`;
      - bare, as a stock, within the universe and for the first row only, where the piece has no dot in it.
    The whole ticker on its exchange still finds its own row, and only that. Nothing is drawn. (EVERY proper
    part of each, and of constructed tickers of every size up to sixteen characters, is the sweeps below.)"""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**AMD)] + [definition(**spec) for spec in LONGER_DOTTED]))
    asked = []
    for spec, with_a_dot_at_an_end in zip(LONGER_DOTTED, (['MAERSK.', '.B'], ['ALIV.', '.SDB'],
                                                          ['BCE.', 'BCE.PR.', '.PR.A', '.A'])):
        row, ticker, venues = definition(**spec), spec['symbol'], venues_of(spec)
        for venue in venues:
            assert accessor.resolve_symbol(ticker, exchange=venue) == [row]          # answered, and remembered
        with_its_exchange = [{'exchange': venue} for venue in venues] + [
            {'exchange': venues[-1], 'sec_type': 'STK', 'universe': 'watch', 'first_only': True}]
        bare = [{}, {'sec_type': 'STK'}, {'universe': 'watch'}, {'first_only': True}]
        assert set(with_a_dot_at_an_end) <= set(near_parts(ticker)) - set(dot_pieces(ticker))
        for part in dot_pieces(ticker) + with_a_dot_at_an_end:
            for hints in with_its_exchange + (bare if '.' not in part else []):
                answer = accessor.resolve_symbol(part, **hints)
                assert answer == [], (f'{part!r} {hints}, a part of the stored {ticker!r}, was answered with '
                                      f'{[(found.conId, found.symbol) for found in answer]}')
            asked.append(part)
        for venue in venues:
            assert accessor.resolve_symbol(ticker, exchange=venue) == [row]
            assert accessor.resolve_symbol(ticker, exchange=venue, first_only=True) == [row]
    assert {'MAERSK', 'ALIV', 'BCE', 'BCE.PR', 'PR', 'PR.A', 'B', 'SDB', 'A'} <= set(asked) and len(asked) == 17, asked


def every_part_of_each_dotted_ticker_finds_no_row(accessor, bystander, specs, asked):
    """ONE catalogue - the ``bystander`` and a row for each of ``specs``, tickers with a dot - and EVERY proper
    part of each of those tickers, under every hint:
      - with the row's route or its listing venue stated (alone; with the security type and the universe; for
        the first row only) every part is asked as a ticker, the dot and all, and finds no row;
      - bare, as a stock, within the universe and for the first row only, every part that has no dot in it
        finds no row (a bare text WITH a dot is `TICKER.EXCHANGE`, and with two it is NEW-WP-27-2);
      - ``Universe.find_symbol``, which compares the whole text, finds nothing for any part.
    The whole ticker is asked on its exchange first, so it is remembered when its parts come, and last. The
    store is in memory (``MemoryStore``); the accessor is production's. Counted into ``asked``: the parts, how
    many were asked bare, how many were a piece the ticker's dots cut it into, and the four kinds of
    ``kinds_of_dotted_part``."""
    rows = [bystander] + [definition(**spec) for spec in specs]
    accessor.library = MemoryStore({'watch': rows})
    accessor.invalidate_resolver_cache()
    universe = Universe('watch', rows)
    for spec in specs:
        row, ticker, venues = definition(**spec), spec['symbol'], venues_of(spec)
        for venue in venues:
            assert accessor.resolve_symbol(ticker, exchange=venue) == [row]          # answered, and remembered
        assert universe.find_symbol(ticker) == row
        for part in near_parts(ticker):
            with_its_exchange = [{'exchange': venue} for venue in venues] + [
                {'exchange': venues[-1], 'sec_type': 'STK', 'universe': 'watch'},
                {'exchange': venues[0], 'first_only': True}]
            bare = [{}, {'sec_type': 'STK'}, {'universe': 'watch'}, {'first_only': True}] if '.' not in part else []
            for hints in with_its_exchange + bare:
                answer = accessor.resolve_symbol(part, **hints)
                assert answer == [], (f'{part!r} {hints}, a part of the stored {ticker!r}, was answered with '
                                      f'{[(found.conId, found.symbol) for found in answer]}')
            found = universe.find_symbol(part)
            assert found is None, f'{part!r}, a part of the held {ticker!r}, found {(found.conId, found.symbol)}'
            asked['a part'] += 1
            asked['bare'] += bool(bare)
            asked['a piece its dots cut it into'] += part in dot_pieces(ticker)
            for kind in kinds_of_dotted_part(part, ticker):
                asked[kind] += 1
        for venue in venues:
            assert accessor.resolve_symbol(ticker, exchange=venue) == [row]
            assert accessor.resolve_symbol(ticker, exchange=venue, first_only=True) == [row]


def a_ticker_that_is_only_the_text_before_a_dot_is_not_the_dotted_ticker(accessor, bystander, spec, asked):
    """The other way round. For each beginning of the dotted ticker that ends just before one of its dots
    (``stems``: `BCE` and `BCE.PR` of BCE.PR.A), a catalogue that holds a row with THAT text as its ticker, on
    the dotted ticker's listing, beside the ``bystander`` - and not the dotted ticker. The shorter text, asked on
    each exchange of the row, finds its row. The dotted ticker, asked there - alone, and with the security type
    and the universe - finds none, and ``Universe.find_symbol`` finds nothing for it: a stored ticker that is
    the text before a dot of the question is not the question. Counted into ``asked``."""
    ticker, venues = spec['symbol'], venues_of(spec)
    for stem in stems(ticker):
        stem_row = definition(**dict(spec, symbol=stem))
        rows = [bystander, stem_row]
        accessor.library = MemoryStore({'watch': rows})
        accessor.invalidate_resolver_cache()
        for venue in venues:
            assert stem_row in accessor.resolve_symbol(stem, exchange=venue)         # answered, and remembered
            for hints in ({'exchange': venue}, {'exchange': venue, 'sec_type': 'STK', 'universe': 'watch'}):
                answer = accessor.resolve_symbol(ticker, **hints)
                assert answer == [], (f'{ticker!r} {hints}, where only {stem!r} is stored, was answered with '
                                      f'{[(found.conId, found.symbol) for found in answer]}')
        found = Universe('watch', rows).find_symbol(ticker)
        assert found is None, f'{ticker!r}, where only {stem!r} is held, found {(found.conId, found.symbol)}'
        asked['only the text before a dot stored'] += 1


@pytest.mark.parametrize('layout', ['each alone', 'all three'])
def test_no_part_of_a_longer_ticker_with_a_dot_names_its_row(db, layout):
    """The sweep: EVERY proper part of `MAERSK.B`, `ALIV.SDB` and `BCE.PR.A` - each stored alone beside a
    bystander, and all three together - under every hint, and nothing drawn
    (``every_part_of_each_dotted_ticker_finds_no_row``): with the row's exchange stated every part, the dot and
    all; bare, every part without a dot; and nothing in ``Universe.find_symbol``. `MAERSK` - six characters -
    does not find `MAERSK.B`, `ALIV` does not find `ALIV.SDB`, and neither `BCE` nor `BCE.PR` finds `BCE.PR.A`.

    And the other way round, each alone: where only `MAERSK`, only `ALIV`, only `BCE` or only `BCE.PR` is
    stored, the dotted ticker finds no row on its exchange and nothing in ``Universe.find_symbol``."""
    accessor = accessor_for(db)
    amd = definition(**AMD)
    asked = collections.Counter()
    for specs in ([[spec] for spec in LONGER_DOTTED] if layout == 'each alone' else [list(LONGER_DOTTED)]):
        every_part_of_each_dotted_ticker_finds_no_row(accessor, amd, specs, asked)
    for spec in LONGER_DOTTED if layout == 'each alone' else ():
        a_ticker_that_is_only_the_text_before_a_dot_is_not_the_dotted_ticker(accessor, amd, spec, asked)
    # eight characters each: 35, 35 and (the dot comes twice) 34 proper parts; 22, 16 and 10 of them without a dot
    assert (asked['a part'], asked['bare']) == (35 + 35 + 34, 22 + 16 + 10), asked
    assert asked['a piece its dots cut it into'] == 2 + 2 + 5, asked
    assert [asked[kind] for kind in (LONG_ROOT, LONG_CLASS, BEFORE_FIRST_OF_TWO, BEFORE_LAST_OF_TWO)] == [1, 1, 1, 1]
    assert asked['only the text before a dot stored'] == (4 if layout == 'each alone' else 0), asked


def test_a_ticker_and_a_longer_text_with_dots_that_starts_with_it_are_two_tickers_whichever_is_stored(db):
    """`BCE` is the New York listing of BCE Inc. and `BCE.PR.A` a preferred share of it in Toronto: the one
    ticker is the text before the first dot of the other, which has two.
      - Only `BCE` stored: `BCE.PR.A` finds no row on any exchange either of the two answers on - NYSE or
        SMART, where the common stock is; TSE - and neither do `BCE.PR`, `BCE.` and `BCE.PR.`. A stored ticker
        that is the text before a dot is not the text. (Each is asked with an exchange: bare, `BCE.PR.A` is the
        defect NEW-WP-27-2 names, `BCE.` the one NEW-WP-27-1 names, and `BCE.PR` reads as BCE on an exchange
        called PR.)
      - Both stored, in either order: each text finds its own row and only that - `BCE` bare, for the first
        row only and on each of its exchanges; `BCE.PR.A` on each of its own, SMART among them, where both are
        routed - and neither is found on the exchange only the other is listed on: `BCE` is not on TSE,
        `BCE.PR.A` not on NYSE. `BCE.PR`, the text before the last dot, finds neither on any of the three."""
    accessor = accessor_for(db)
    amd, common, preferred = definition(**AMD), definition(**BCE), definition(**BCE_PR_A)
    of_the_common, of_the_preferred = venues_of(BCE), venues_of(BCE_PR_A)
    assert (of_the_common, of_the_preferred) == (['SMART', 'NYSE'], ['SMART', 'TSE'])
    accessor.update(Universe('watch', [common, amd]))
    assert accessor.resolve_symbol('BCE') == [common]
    for text in ('BCE.PR.A', 'BCE.PR', 'BCE.', 'BCE.PR.'):
        for venue in ('NYSE', 'SMART', 'TSE'):
            for hints in ({'exchange': venue}, {'exchange': venue, 'sec_type': 'STK', 'universe': 'watch'}):
                answer = accessor.resolve_symbol(text, **hints)
                assert answer == [], (f'{text!r} {hints} was answered with the row of `BCE`: '
                                      f'{[(found.conId, found.symbol) for found in answer]}')
    for rows in ([common, preferred, amd], [preferred, common, amd]):
        accessor.update(Universe('watch', rows))
        questions = [('BCE', {}, [common]), ('BCE', {'first_only': True}, [common])]
        questions += [('BCE', {'exchange': venue}, [common]) for venue in of_the_common]
        questions += [('BCE.PR.A', {'exchange': venue}, [preferred]) for venue in of_the_preferred]
        questions += [('BCE.PR.A', {'exchange': venue, 'first_only': True}, [preferred]) for venue in of_the_preferred]
        questions += [('BCE', {'exchange': 'TSE'}, []), ('BCE.PR.A', {'exchange': 'NYSE'}, [])]
        questions += [('BCE.PR', {'exchange': venue}, []) for venue in ('NYSE', 'SMART', 'TSE')]
        for question, hints, expected in questions:
            answer = accessor.resolve_symbol(question, **hints)
            assert answer == expected, (
                f'{question!r} {hints}, with {[row.symbol for row in rows]} stored, was answered with '
                f'{[(found.conId, found.symbol) for found in answer]}')


def test_no_part_of_a_dotted_ticker_of_any_size_names_its_row(db):
    """However many characters stand before the dot, however many after it, and with two dots or three - shown
    for the 41 constructed tickers of ``DOTTED_TICKERS``, none longer than SIXTEEN characters: a root of EVERY
    length from one character to fifteen, every number of characters after the dot from none to fourteen, four
    that are long on both sides of the dot, six tickers with two dots and two with three. Each is stored alone
    beside a bystander, on EACH of four listings in turn (routed directly; through SMART, listed in Toronto and
    in New York; with no listing venue) - which listing a ticker of a given size is on is not left to the pool -
    and EVERY proper part of it finds no row, with the row's exchange stated the dot and all, bare where it has
    no dot, and nothing in ``Universe.find_symbol`` (``every_part_of_each_dotted_ticker_finds_no_row``). So
    fourteen of the fifteen characters before a dot do not find the ticker, and neither do the fifteen; nor does
    the text before the first dot, the second or the third.

    And the other way round, for every beginning of every one of them that ends before a dot: where only a row
    with that text as its ticker is stored, the dotted ticker finds no row.

    Then all 41 in one catalogue: they begin alike, and each, asked whole on its exchange, finds its own row
    and only that. Nothing is drawn: the same questions in every run, and what was asked is counted - a text
    before a dot of every length from one character to fifteen among it. A lookup that changes its mind only
    for a ticker of more than sixteen characters, or for one with four dots, is not told apart by this."""
    accessor = accessor_for(db)
    bystander = definition(**POOL_BYSTANDER)
    asked, roots_asked = collections.Counter(), set()
    for spec in dotted_pool():
        for listing in DOTTED_LISTINGS:
            on_that_listing = dict(spec, **listing)
            every_part_of_each_dotted_ticker_finds_no_row(accessor, bystander, [on_that_listing], asked)
            a_ticker_that_is_only_the_text_before_a_dot_is_not_the_dotted_ticker(accessor, bystander, on_that_listing,
                                                                                 asked)
        roots_asked.add(len(before_the_dot(spec['symbol'])))
    assert roots_asked == set(range(1, 16)), sorted(roots_asked)                    # one character ... fifteen
    listings_each = len(DOTTED_LISTINGS)
    assert listings_each == 4 and {tuple(venues_of(listing)) for listing in DOTTED_LISTINGS} == {
        tuple(venues_of(spec)) for spec in dotted_pool()}
    assert asked['a part'] == listings_each * sum(len(near_parts(ticker)) for ticker in DOTTED_TICKERS), asked
    assert (asked['a part'], asked['bare']) == (listings_each * 2908, listings_each * 1721), asked
    # one dot: two pieces (one where the dot comes last); two dots: five (four); three dots: eight
    assert asked['a piece its dots cut it into'] == listings_each * ((31 * 2 + 2 * 1) + (5 * 5 + 4) + 2 * 8), asked
    # roots of five characters ... fifteen, four long on both sides, three with two dots; three characters after
    # the one dot ... fourteen, and those four
    assert (asked[LONG_ROOT], asked[LONG_CLASS]) == (listings_each * (11 + 4 + 3), listings_each * (12 + 4)), asked
    assert asked[BEFORE_FIRST_OF_TWO] == asked[BEFORE_LAST_OF_TWO] == listings_each * 6, asked
    assert asked['only the text before a dot stored'] == listings_each * (33 + 6 * 2 + 2 * 3), asked   # a stem per dot

    pool = [definition(**spec) for spec in dotted_pool()]
    accessor.library = MemoryStore({'watch': [bystander] + pool})
    accessor.invalidate_resolver_cache()
    universe = Universe('watch', [bystander] + pool)
    for spec, row in zip(dotted_pool(), pool):
        for venue in venues_of(spec):
            for hints in ({'exchange': venue}, {'exchange': venue, 'first_only': True},
                          {'exchange': venue, 'sec_type': 'STK', 'universe': 'watch'}):
                answer = accessor.resolve_symbol(row.symbol, **hints)
                assert answer == [row], (f'{row.symbol!r} {hints}, with all {len(pool)} stored, was answered with '
                                         f'{[(found.conId, found.symbol) for found in answer]}')
        assert universe.find_symbol(row.symbol) == row


DOTTED_LISTINGS = (dict(exchange='LSE', primary='LSE', currency='GBP', valid='LSE,SMART'),      # routed directly
                   dict(exchange='SMART', primary='TSE', currency='CAD', valid='SMART,TSE'),    # through SMART
                   dict(exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE'),
                   dict(exchange='SEHK', primary='', currency='HKD', valid='SEHK'))             # no listing venue


def test_for_all_tickers_with_a_dot_no_proper_part_names_the_row(db):
    """The same for ALL tickers of SEVEN shapes (``dotted_tickers``), each stored alone beside a
    bystander on a drawn listing (directly routed, routed through SMART, with no listing venue):
    a root of one to four letters with a dot after it (`BP.`), and the same root with a class
    after the dot (`TECK.B`) - the two shapes this property once drew and no other, when a
    lookup that read the text before the dot as the ticker from FIVE characters on, from three
    characters after the dot on, or for two dots passed it - and: a root of five to thirteen
    letters with a dot after it and with a class after the dot (`MAERSK.B`), a short root with
    three to eleven characters after the dot (`ALIV.SDB`), a long root with a long class, and a
    ticker with TWO dots (`BCE.PR.A`). All seven shapes in every example - which of them is asked
    is not a draw.

    With the row's route or its listing venue stated, every proper part of the ticker finds no
    row in the catalogue; bare, every part that has no dot in it finds none; and
    ``Universe.find_symbol``, which has no `TICKER.EXCHANGE` reading, finds nothing for any
    part. (A part that happens to be the bystander's whole ticker finds the bystander, and only
    it.) The whole ticker, asked first and last, finds its row on its exchange and in the
    universe. The store is in memory here, as in the properties below; the accessor is
    production's. The test counts the parts it asked and how many were the text before a dot.

    And the other way round, for every ticker drawn: where only a row whose ticker is the text
    before one of its dots is stored, the dotted ticker finds no row on that row's exchanges.

    It also counts, and asserts for EVERY example: a text of five or more characters before the
    dot (three times: the long root alone, with a class and with a long class), the text before
    the dot of a ticker with three or more characters after it (twice), and the text before the
    first and before the last dot of the ticker with two. No drawn ticker is longer than sixteen
    characters; how many characters the long root and the long class have is a draw, and every
    length is the sweep above."""
    accessor = accessor_for(db)
    bystander = definition(**AMD)
    examples, asked = 60, collections.Counter()

    @settings(max_examples=examples, deadline=None)
    @given(tickers=dotted_tickers(), listing=st.sampled_from(DOTTED_LISTINGS))
    def check(tickers, listing):
        assert len(tickers) == 7 and max(len(ticker) for ticker in tickers) <= MAX_TICKER
        assert collections.Counter(kind for ticker in tickers for part in near_parts(ticker)
                                   for kind in kinds_of_dotted_part(part, ticker)) == KINDS_IN_EVERY_DRAW, (
            f'not the seven shapes: {tickers}')                    # ... in THIS example
        for index, ticker in enumerate(tickers):
            spec = dict(listing, con_id=46681391 + index, symbol=ticker)
            row, venues = definition(**spec), venues_of(spec)
            accessor.library = MemoryStore({'watch': [bystander, row]})
            accessor.invalidate_resolver_cache()
            universe = Universe('watch', [bystander, row])
            for venue in venues:
                assert accessor.resolve_symbol(ticker, exchange=venue) == [row]
            assert universe.find_symbol(ticker) == row
            for part in near_parts(ticker):
                named = [bystander] if part == bystander.symbol else []
                for hints in [{'exchange': venue} for venue in venues] + (
                        [{}, {'universe': 'watch'}] if '.' not in part else []):
                    answer = accessor.resolve_symbol(part, **hints)
                    assert answer == [found for found in named if asked_for(found, part, hints.get('exchange', ''))], (
                        f'{part!r} {hints}, a part of the stored {ticker!r}: '
                        f'answered with {[(found.conId, found.symbol) for found in answer]}')
                found = universe.find_symbol(part)
                assert found == (named[0] if named else None), (
                    f'{part!r}, a part of the held {ticker!r}, found {found and (found.conId, found.symbol)}')
                asked['a part'] += 1
                asked['before the dot'] += part == before_the_dot(ticker)
                for kind in kinds_of_dotted_part(part, ticker):
                    asked[kind] += 1
            for venue in venues:
                assert accessor.resolve_symbol(ticker, exchange=venue) == [row]
            a_ticker_that_is_only_the_text_before_a_dot_is_not_the_dotted_ticker(accessor, bystander, spec, asked)

    check()
    assert asked['before the dot'] >= 2 * examples and asked['a part'] >= 6 * examples, asked
    assert asked['before the dot'] >= 7 * examples, asked                        # one for each of the seven tickers
    for kind, in_every_example in KINDS_IN_EVERY_DRAW.items():
        assert asked[kind] >= in_every_example * examples, (kind, asked)
    assert asked['only the text before a dot stored'] >= 8 * examples, asked     # a stem per dot: 6 + 2


def test_an_exchange_hint_that_is_only_near_a_stored_venue_finds_no_row(db):
    """IB's `TSE` is Toronto and `TSEJ` is Tokyo. The Tokyo listing 4391 asked for on TSE - a
    prefix of its venue - is not found, and Royal Bank of Canada, listed in Toronto, is not
    found on TSEJ - a text its venue is a prefix of. Nor is BHP found on SX (a suffix of ASX),
    on ASXCEN (ASX Centre Point, another venue) or on SMART: the Sydney row is VALID on SMART,
    which is neither its route nor its listing venue. By ticker, by conId and written as
    `TICKER.EXCHANGE`; the route and the listing venue themselves, whole, still find the row."""
    accessor = accessor_for(db)
    tokyo, toronto, sydney = definition(**TOKYO_4391), definition(**RY_TORONTO), definition(**BHP_ASX)
    accessor.update(Universe('watch', [tokyo, toronto, sydney]))
    assert sydney.validExchanges == 'ASX,SMART' and (sydney.exchange, sydney.primaryExchange) == ('ASX', 'ASX')
    assert accessor.resolve_symbol('4391', exchange='TSEJ') == [tokyo]
    assert accessor.resolve_symbol('RY', exchange='TSE') == [toronto]                # its listing venue
    assert accessor.resolve_symbol('RY', exchange='SMART') == [toronto]              # its route
    for text, exchange in (('4391', 'TSE'), ('RY', 'TSEJ'), ('BHP', 'SX'), ('BHP', 'ASXCEN'), ('BHP', 'SMART'),
                           (128221987, 'TSE'), (4458964, 'TSEJ')):
        assert accessor.resolve_symbol(text, exchange=exchange) == [], (
            f'{text!r} on {exchange!r} was answered with a row that is neither routed nor listed there')
    assert accessor.resolve_symbol('4391.TSE') == [] and accessor.resolve_symbol('RY.TSEJ') == []
    assert accessor.resolve_symbol('4391.TSEJ') == [tokyo] and accessor.resolve_symbol('RY.TSE') == [toronto]


def test_a_row_is_not_found_on_a_venue_it_is_merely_valid_on(db):
    """IB says of every instrument which venues it is VALID on, and a venue a row is valid on is
    neither its route nor its listing venue. The Sydney row asked on SMART, above, is a row
    routed directly; this is the other way round, and the common one. Apple is stored the way
    the catalogue stores a US stock - routed through SMART, listed on NASDAQ - and is valid on
    SMART, NASDAQ, ARCA and BATS.
      - Asked on ARCA or on BATS it finds no row: by ticker, by conId, written `AAPL.ARCA`, with
        the security type and the universe stated, and for the first row only. On NASDAQ and on
        SMART it finds the row. Everything is asked twice, so the answers for NASDAQ and SMART
        are remembered when ARCA and BATS are asked again, and do not become theirs.
      - The copy IB lists for the same share on ARCA - routed there directly, listed on NASDAQ,
        valid on the same four - is found on ARCA and on NASDAQ, and not on BATS or on SMART.
      - Both rows stored: ARCA finds the copy only, SMART the SMART row only, NASDAQ both, BATS
        neither.
      - A row with no listing venue - an option routed through SMART and valid on CBOE and AMEX
        as well - is found on SMART and on neither of those."""
    accessor = accessor_for(db)
    apple, on_arca, amd = definition(**AAPL_EVERYWHERE), definition(**AAPL_ON_ARCA), definition(**AMD)
    accessor.update(Universe('watch', [amd, apple]))
    assert apple.validExchanges == 'SMART,NASDAQ,ARCA,BATS' and (apple.exchange, apple.primaryExchange) == (
        'SMART', 'NASDAQ')
    for attempt in ('from the store', 'remembered'):
        for venue in ('NASDAQ', 'SMART'):
            for question, hints in (('AAPL', {'exchange': venue}), (265598, {'exchange': venue}),
                                    (f'AAPL.{venue}', {}), ('AAPL', {'exchange': venue, 'first_only': True})):
                assert accessor.resolve_symbol(question, **hints) == [apple], (question, hints, attempt)
        for venue in ('ARCA', 'BATS'):
            for question, hints in (('AAPL', {'exchange': venue}), (265598, {'exchange': venue}),
                                    (f'AAPL.{venue}', {}),
                                    ('AAPL', {'exchange': venue, 'sec_type': 'STK', 'universe': 'watch'}),
                                    ('AAPL', {'exchange': venue, 'first_only': True}),
                                    (265598, {'exchange': venue, 'first_only': True})):
                answer = accessor.resolve_symbol(question, **hints)
                assert answer == [], (
                    f'{question!r} {hints} ({attempt}) was answered with a row that is only VALID on {venue}: '
                    f'{[(found.conId, found.exchange, found.primaryExchange) for found in answer]}')

    accessor.update(Universe('watch', [amd, on_arca]))
    assert (on_arca.exchange, on_arca.primaryExchange) == ('ARCA', 'NASDAQ')
    assert on_arca.validExchanges == apple.validExchanges
    for question in ('AAPL', 265598):
        assert accessor.resolve_symbol(question, exchange='ARCA') == [on_arca]
        assert accessor.resolve_symbol(question, exchange='NASDAQ') == [on_arca]
        for venue in ('BATS', 'SMART'):
            assert accessor.resolve_symbol(question, exchange=venue) == [], (
                f'{question!r} on {venue}: the ARCA copy is only valid there')

    accessor.update(Universe('portfolio', [apple]))                # ... beside the copy in `watch`
    for question in ('AAPL', 265598):
        assert accessor.resolve_symbol(question, exchange='ARCA') == [on_arca], f'{question!r} on ARCA'
        assert accessor.resolve_symbol(question, exchange='SMART') == [apple], f'{question!r} on SMART'
        assert accessor.resolve_symbol(question, exchange='BATS') == [], f'{question!r} on BATS'
    assert accessor.resolve_symbol('AAPL', exchange='NASDAQ') == [apple, on_arca]

    option = definition(**dict(AAPL_PUT, valid='SMART,CBOE,AMEX'))
    accessor.update(Universe('derivs', [option]))
    assert (option.exchange, option.primaryExchange) == ('SMART', '')
    for question in ('AAPL', 700010):
        assert accessor.resolve_symbol(question, exchange='SMART', sec_type='OPT') == [option]
        for venue in ('CBOE', 'AMEX'):
            assert accessor.resolve_symbol(question, exchange=venue, sec_type='OPT') == [], (
                f'{question!r} as an option on {venue}: the row is only valid there')
            assert accessor.resolve_symbol(question, exchange=venue) == []


def test_a_security_type_hint_that_is_only_near_a_stored_type_finds_no_row(db):
    """IB's security types hold one another too: IOPT (a structured product) ends in OPT and
    CONTFUT (a continuous future) in FUT. An option is not found as OP or as IOPT, a future not
    as UT or as CONTFUT; each is found by its own type, whole."""
    accessor = accessor_for(db)
    put, future, stock = definition(**AAPL_PUT), definition(**ES_DEC), definition(**AAPL)
    accessor.update(Universe('derivs', [put, future, stock]))
    assert accessor.resolve_symbol('AAPL', sec_type='OPT') == [put]
    assert accessor.resolve_symbol('ES', sec_type='FUT') == [future]
    for text, sec_type in (('AAPL', 'OP'), ('AAPL', 'IOPT'), ('ES', 'UT'), ('ES', 'CONTFUT'), (700010, 'IOPT')):
        assert accessor.resolve_symbol(text, sec_type=sec_type) == [], (
            f'{text!r} as {sec_type!r} was answered with a row of another security type')
    assert accessor.resolve_symbol('AAPL', sec_type='STK') == [stock]


def test_a_universe_name_that_is_only_near_a_stored_one_is_no_universe(db):
    """The fourth part of a question, and the key of every write. `watch` and `watchlist` are
    two universes; `watc`, `atch`, `watchlis`, `watchX` and `wtach` are none. A name that is
    part of a universe's name, holds one or is a keystroke away from one reads no rows - as a
    hint, by ticker and by conId, and from ``get`` - and deleting it deletes nothing. Each whole
    name reads its own rows; inserting into `watc` makes a universe of that name and leaves
    `watch` as it was; deleting `watch` leaves `watchlist`."""
    accessor = accessor_for(db)
    sydney, amd, adr = definition(**BHP_ASX), definition(**AMD), definition(**BHP_ADR)
    accessor.update(Universe('watch', [sydney, amd]))
    accessor.update(Universe('watchlist', [adr]))
    assert accessor.resolve_symbol('BHP', universe='watch') == [sydney]
    assert accessor.resolve_symbol('BHP', universe='watchlist') == [adr]
    for name in ('watc', 'atch', 'watchlis', 'watchX', 'wtach'):
        assert accessor.resolve_symbol('BHP', universe=name) == [], f'the universe hint {name!r} read a universe'
        assert accessor.resolve_symbol(4036812, universe=name) == [], f'the universe hint {name!r} read a universe'
        assert accessor.get(name).security_definitions == [], f'get({name!r}) read another universe'
        accessor.delete(name)
        assert accessor_for(db).list_universes() == ['watch', 'watchlist'], f'deleting {name!r} deleted a universe'
    accessor.insert('watc', amd)
    assert stored(db, 'watc') == [amd] and stored(db, 'watch') == [sydney, amd] and stored(db, 'watchlist') == [adr]
    accessor.delete('watch')
    assert accessor_for(db).list_universes() == ['watc', 'watchlist'] and stored(db, 'watchlist') == [adr]


def test_today_the_catalogue_compares_a_ticker_and_a_security_type_as_written_too(db):
    """TODAY, pinned by name beside the exchange pin above: a ticker and a security type are
    compared character for character as well. Another case, a space before or after, the
    spellings other sources use for IB's `BRK B` (`BRKB`, `BRK.B`, `BRK-B`) and Hong Kong's
    `0700` without its zero find nothing. None of these names ANOTHER instrument - unlike the
    near misses above, which do - so reading one as the stored spelling is a convenience the
    owner may add, at the catalogue or in front of it; this pin is then the one to revise."""
    accessor = accessor_for(db)
    sydney, class_b, tencent, put = (definition(**row) for row in (BHP_ASX, BRK_B, TENCENT, AAPL_PUT))
    accessor.update(Universe('watch', [sydney, class_b, tencent, put]))
    assert accessor.resolve_symbol('BHP') == [sydney] and accessor.resolve_symbol('BRK B') == [class_b]
    assert accessor.resolve_symbol('0700') == [tencent] and accessor.resolve_symbol('AAPL', sec_type='OPT') == [put]
    for text in ('bhp', 'Bhp', ' BHP', 'BHP ', 'BRKB', 'BRK.B', 'BRK-B', 'BRK  B', '700', '00700'):
        assert accessor.resolve_symbol(text) == [], text
    for sec_type in ('opt', 'Opt', ' OPT', 'OPT '):
        assert accessor.resolve_symbol('AAPL', sec_type=sec_type) == [], sec_type
    for exchange in (' ASX', 'ASX '):
        assert accessor.resolve_symbol('BHP', exchange=exchange) == [], exchange


# ---------------------------------------------------------------------------
# NEAR MISSES through trader_service, the SDK and dispatched commands
# ---------------------------------------------------------------------------

@pytest.fixture
def near_stack(db, monkeypatch):
    """BHP (Sydney), AMD and the Tokyo listing whose ticker is 4391 in `watch`; Royal Bank of
    Canada, listed in Toronto, in `ca`. IB lists those four and nothing else unless a test
    says so. The real SDK over the real service methods; the CLI's own catalogue handle and
    the proposal store open the same temp database."""
    config = catalogue_config(monkeypatch, db)
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BHP_ASX), definition(**AMD), definition(**TOKYO_4391)]))
    accessor.update(Universe('ca', [definition(**RY_TORONTO)]))
    service = Service(accessor, ib=listings(BHP_ASX, AMD, TOKYO_4391, RY_TORONTO))
    sdk = sdk_for(service)
    sdk._container = SimpleNamespace(config=lambda: config)        # where `propose` would store a proposal
    return SimpleNamespace(db=db, accessor=accessor, service=service, sdk=sdk)


@pytest.mark.parametrize('text', ['BH', 'B', 'HP', 'BHPX', 'BPH'],
                         ids=['a proper prefix', 'its first letter', 'a proper suffix', 'one character more',
                              'two letters swapped'])
def test_a_text_near_a_stored_ticker_is_not_that_ticker_for_the_service_or_the_sdk(near_stack, text):
    """BHP is stored and the text is not. trader_service answers the text with no row, the SDK
    resolves it to nothing, and an order typed with it - by quantity, by amount, a buy or a
    sell - is refused and never reaches the order RPC. (The SDK's own listing predicate checks
    the conId, the type, the exchange and the currency of a row and never its symbol: were the
    catalogue to answer `BH` with the BHP row, the order would go out for BHP.) What IB is then
    asked about is the text as typed, never its stored neighbour."""
    service, sdk = near_stack.service, near_stack.sdk
    assert service.resolve_symbol(text) == [] and service.resolve_symbol(text, sec_type='STK') == []
    assert sdk.resolve(text) == []
    with pytest.raises(ValueError, match=f'Could not resolve symbol: {text}$'):
        sdk._resolve_contract(text)
    for order in (lambda: sdk.buy(text, quantity=140, market=True),
                  lambda: sdk.sell(text, quantity=140, market=True),
                  lambda: sdk.buy(text, amount=5250.0, limit_price=41.37)):
        with pytest.raises(ValueError, match=f'Could not resolve symbol: {text}$'):
            order()
    assert service.orders == [], f'an order typed as {text} went out for conId {service.sent_conids()}'
    assert set(service.asked_of_ib()) == {(text, 'STK', '', '')}
    assert sdk.resolve('BHP') == [definition(**BHP_ASX)]                       # the whole ticker is still BHP


def test_a_stored_ticker_does_not_stand_in_for_the_instrument_a_shorter_text_names(near_stack):
    """`BH` is a listing of its own (Biglari Holdings) that the catalogue does not hold; BHP is
    held. IB lists BH: the text resolves to BH and the order typed as BH is an order for BH -
    the stored BHP row neither answers for it nor hides it from IB."""
    service, sdk = near_stack.service, near_stack.sdk
    service.ib_script = listings(BHP_ASX, AMD, TOKYO_4391, RY_TORONTO, BH)
    assert sdk.resolve('BH') == [definition(**BH)]
    sdk.buy('BH', quantity=140, market=True)
    assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [(316162093, 'BH')]


@pytest.mark.parametrize('stored_first', ['BHP', 'BH'])
def test_the_whole_ticker_is_traded_when_a_ticker_it_is_part_of_is_stored_beside_it(db, stored_first):
    """BH and BHP both stored, in either order: `BH` is the one BH row - not two candidates, and
    not the BHP row because it was stored first - and `BHP` is the one BHP row. Each order goes
    out for its own conId and IB is not asked."""
    rows = [definition(**BHP_ASX), definition(**BH)] if stored_first == 'BHP' else [
        definition(**BH), definition(**BHP_ASX)]
    accessor = accessor_for(db)
    accessor.update(Universe('watch', rows))
    service = Service(accessor, ib=listings(BHP_ASX, BH))
    sdk = sdk_for(service)
    assert service.resolve_symbol('BH') == [definition(**BH)]
    assert sdk.resolve('BH') == [definition(**BH)] and sdk.resolve('BHP') == [definition(**BHP_ASX)]
    sdk.buy('BH', quantity=140, market=True)
    sdk.sell('BHP', quantity=25, market=True)
    assert service.sent_conids() == [316162093, 4036812]
    assert service.ib_requests == []


@pytest.mark.parametrize('beside', ['alone', 'beside BRK A'])
def test_the_first_word_of_a_two_word_ticker_is_not_ordered_as_that_ticker(db, beside):
    """BRK B is stored - alone, and beside BRK A - and IB lists the class shares and no ticker
    `BRK`. The running service has answered `BRK B` and remembers it. It answers `BRK` with no
    row - bare, as a stock, on the exchange the shares are listed on - the SDK resolves it to
    nothing, and an order typed as `BRK` - a buy or a sell, by quantity or by amount - is
    refused and never reaches the order RPC: not for the one class share there is, and not as
    a choice between the two. What IB is asked about is `BRK` as typed, never a class share.
    `BRK B` typed whole is still the class B share and is ordered as that; and `BRK A` typed
    whole is the class A share - from IB where only BRK B is stored: a ticker that differs in
    its second word is another instrument, never the stored one."""
    accessor = accessor_for(db)
    class_a, class_b = definition(**BRK_A), definition(**BRK_B)
    accessor.update(Universe('watch', ([class_b] if beside == 'alone' else [class_a, class_b])
                             + [definition(**BHP_ASX)]))
    service = Service(accessor, ib=listings(BRK_A, BRK_B, BHP_ASX))
    sdk = sdk_for(service)
    assert sdk.resolve('BRK B') == [class_b] and service.ib_requests == []     # answered, and remembered
    for hints in ({}, {'sec_type': 'STK'}, {'exchange': 'NYSE', 'sec_type': 'STK'}):
        answer = service.resolve_symbol('BRK', **hints)
        assert answer == [], f'trader_service answered BRK {hints} with {[(row.conId, row.symbol) for row in answer]}'
    resolved = sdk.resolve('BRK')
    assert resolved == [], f'the SDK resolved BRK to {[(row.conId, row.symbol) for row in resolved]}'
    with pytest.raises(ValueError, match='Could not resolve symbol: BRK$'):
        sdk._resolve_contract('BRK')
    for order in (lambda: sdk.buy('BRK', quantity=140, market=True),
                  lambda: sdk.sell('BRK', quantity=140, market=True),
                  lambda: sdk.buy('BRK', amount=5250.0, limit_price=41.37)):
        with pytest.raises(ValueError, match='Could not resolve symbol: BRK$'):
            order()
    assert service.orders == [], f'an order typed as BRK went out for conId {service.sent_conids()}'
    assert set(service.asked_of_ib()) == {('BRK', 'STK', '', '')}
    assert sdk.resolve('BRK B') == [class_b]
    sdk.buy('BRK B', quantity=140, market=True)
    sdk.sell('BRK A', quantity=3, market=True)
    assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
        (72063691, 'BRK B'), (72063588, 'BRK A')]


@pytest.mark.parametrize('held,typed', [(GOOGL, GOOG), (GOOG, GOOGL), (JPM_PRC, JPM), (JPM, JPM_PRC)],
                         ids=['GOOG beside a stored GOOGL', 'GOOGL beside a stored GOOG',
                              'JPM beside a stored JPM PRC', 'JPM PRC beside a stored JPM'])
def test_an_order_typed_for_one_listing_is_not_an_order_for_the_stored_ticker_that_starts_like_it(db, held, typed):
    """IB lists both instruments and the catalogue holds ONE of them. The text typed is the
    OTHER's ticker: four of the stored GOOGL's five characters; the stored GOOG and one
    character more; the first word of the stored preferred share; the stored common stock's
    ticker and a second word. The running service has answered the stored ticker and
    remembers it; it has no row for the text - bare, as a stock, or on the exchange both are
    listed on. The SDK resolves the text to the listing typed, from IB, and the order goes out
    for THAT conId and carries that ticker: the stored neighbour neither answers for the text
    nor hides it from IB, which is asked for the text as typed."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**held), definition(**AMD)]))
    service = Service(accessor, ib=listings(GOOGL, GOOG, JPM, JPM_PRC, AMD))
    sdk = sdk_for(service)
    text, beside = typed['symbol'], f'beside a stored {held["symbol"]}'
    assert sdk.resolve(held['symbol']) == [definition(**held)] and service.ib_requests == []   # ... and remembered
    for hints in ({}, {'sec_type': 'STK'}, {'exchange': typed['primary'], 'sec_type': 'STK'}):
        answer = service.resolve_symbol(text, **hints)
        assert answer == [], (
            f'trader_service answered {text} {hints} {beside} with {[(row.conId, row.symbol) for row in answer]}')
    resolved = sdk.resolve(text)
    assert resolved == [definition(**typed)], (
        f'the SDK resolved {text} {beside} to {[(row.conId, row.symbol) for row in resolved]}')
    sdk.buy(text, quantity=140, market=True)
    assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
        (typed['con_id'], text)], f'`buy {text}` {beside} sent an order for conId {service.sent_conids()}'
    assert set(service.asked_of_ib()) == {(text, 'STK', '', '')}
    assert sdk.resolve(held['symbol']) == [definition(**held)]                 # the stored ticker is still itself


@pytest.mark.parametrize('first,second', [(GOOGL, GOOG), (GOOG, GOOGL), (JPM_PRC, JPM), (JPM, JPM_PRC),
                                          (BRK_A, BRK_B)],
                         ids=lambda row: row['symbol'])
def test_two_stored_tickers_that_start_alike_are_each_traded_as_themselves(db, first, second):
    """Both stored, in the order named: each ticker is its own one row for trader_service and
    for the SDK - not two candidates, and not the other row because that one was stored first
    or is the longer - each order goes out for its own conId, and IB is not asked."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**first), definition(**second)]))
    service = Service(accessor, ib=listings(first, second))
    sdk = sdk_for(service)
    for spec in (first, second):
        for answer in (service.resolve_symbol(spec['symbol']), sdk.resolve(spec['symbol'])):
            assert answer == [definition(**spec)], (
                f'{spec["symbol"]} was answered with {[(row.conId, row.symbol) for row in answer]}')
    sdk.buy(first['symbol'], quantity=140, market=True)
    sdk.sell(second['symbol'], quantity=25, market=True)
    assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
        (first['con_id'], first['symbol']), (second['con_id'], second['symbol'])]
    assert service.ib_requests == []


@pytest.mark.parametrize('held,typed,meant', [(BRK_B, 'BRK', None), (GOOGL, 'GOOG', GOOG), (JPM_PRC, 'JPM', JPM),
                                              (GOOG, 'GOOGL', GOOGL)],
                         ids=['BRK beside a held BRK B', 'GOOG beside a held GOOGL', 'JPM beside a held JPM PRC',
                              'GOOGL beside a held GOOG'])
def test_the_contract_of_a_held_position_is_not_used_for_a_text_that_is_only_near_its_ticker(db, held, typed, meant):
    """Before it asks the catalogue, the SDK looks the text up among the positions it has
    shown (``portfolio()`` keeps each holding's contract by ticker, so that a held instrument
    is traded without resolving it again). That memory names a position by its WHOLE ticker
    too. The catalogue is empty and one position is held and remembered: `buy BRK` beside a
    held BRK B is refused and nothing is sent; `buy GOOG` beside a held GOOGL, `buy JPM`
    beside a held JPM PRC and `buy GOOGL` beside a held GOOG are orders for the listing typed,
    from IB. The held ticker, typed whole, is traded from the remembered contract."""
    service = Service(accessor_for(db), ib=listings(BRK_A, BRK_B, GOOGL, GOOG, JPM, JPM_PRC))
    sdk = sdk_for(service)
    holding = Contract(conId=held['con_id'], symbol=held['symbol'], secType='STK', exchange=held['primary'],
                       currency=held['currency'])                  # as IB reports a holding: on its listing exchange
    sdk._contract_map[held['symbol']] = sdk._to_contract(holding)   # what portfolio() keeps for the row
    if meant is None:
        with pytest.raises(ValueError, match=f'Could not resolve symbol: {typed}$'):
            sdk.buy(typed, quantity=140, market=True)
        assert service.orders == [], f'`buy {typed}` sent an order for the held conId {service.sent_conids()}'
    else:
        sdk.buy(typed, quantity=140, market=True)
        assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
            (meant['con_id'], typed)], f'`buy {typed}` beside a held {held["symbol"]} sent {service.sent_conids()}'
    assert set(service.asked_of_ib()) == {(typed, 'STK', '', '')}
    asked_the_catalogue = len(service.local_questions)
    sdk.sell(held['symbol'], quantity=25, market=True)
    assert (service.orders[-1]['contract'].conId, service.orders[-1]['contract'].symbol) == (
        held['con_id'], held['symbol'])
    assert len(service.local_questions) == asked_the_catalogue and set(service.asked_of_ib()) == {
        (typed, 'STK', '', '')}, 'the held ticker was resolved again instead of traded from its remembered contract'


@pytest.mark.parametrize('argv', [
    ('resolve', 'BH'),
    ('buy', 'BH', '--market', '--quantity', '140'),
    ('sell', 'BH', '--limit', '41.37', '--quantity', '140'),
    ('snapshot', 'BH', '--source', 'ib'),
    ('universe', 'add', 'us_watch', 'BH'),
    ('propose', 'BH', 'BUY', '--market', '--quantity', '140'),
], ids=lambda argv: ' '.join(argv[:2]))
def test_no_dispatched_command_takes_a_text_near_a_stored_ticker_for_that_ticker(near_stack, capsys, argv):
    """The same through the real parser and dispatch: `BH` typed where BHP is stored is not
    resolved, ordered, quoted, added to a universe or proposed as BHP. The command says it
    could not resolve the text and names no BHP."""
    out = run_cli(near_stack.sdk, capsys, *argv)
    service = near_stack.service
    assert service.orders == [], f'`{" ".join(argv)}` sent an order for conId {service.sent_conids()}'
    assert service.snapshots == [], f'`{" ".join(argv)}` took a quote for {[c.symbol for c in service.snapshots]}'
    assert stored(near_stack.db, 'us_watch') == [], f'`{" ".join(argv)}` stored a row'
    assert ProposalStore(near_stack.db).query() == [], f'`{" ".join(argv)}` stored a proposal'
    assert 'Could not resolve' in out and 'BHP' not in out and '4036812' not in out, out


@pytest.fixture
def class_share_stack(db, monkeypatch):
    """BRK B, GOOGL and AMD in `watch`. IB lists those three, BRK A and GOOG - and no ticker
    `BRK`. The real SDK over the real service methods; the CLI's own catalogue handle and the
    proposal store open the same temp database."""
    config = catalogue_config(monkeypatch, db)
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BRK_B), definition(**GOOGL), definition(**AMD)]))
    service = Service(accessor, ib=listings(BRK_A, BRK_B, GOOGL, GOOG, AMD))
    sdk = sdk_for(service)
    sdk._container = SimpleNamespace(config=lambda: config)        # where `propose` would store a proposal
    return SimpleNamespace(db=db, accessor=accessor, service=service, sdk=sdk)


@pytest.mark.parametrize('argv', [
    ('resolve', 'BRK'),
    ('buy', 'BRK', '--market', '--quantity', '140'),
    ('sell', 'BRK', '--limit', '41.37', '--quantity', '140'),
    ('snapshot', 'BRK', '--source', 'ib'),
    ('universe', 'add', 'us_watch', 'BRK'),
    ('propose', 'BRK', 'BUY', '--market', '--quantity', '140'),
], ids=lambda argv: ' '.join(argv[:2]))
def test_no_dispatched_command_takes_the_first_word_of_a_stored_ticker_for_that_ticker(class_share_stack, capsys,
                                                                                         argv):
    """Through the real parser and dispatch: `BRK` typed where BRK B is stored is not resolved,
    ordered, quoted, added to a universe or proposed as the class B share. The command says it
    could not resolve the text and shows no class share."""
    out = run_cli(class_share_stack.sdk, capsys, *argv)
    service = class_share_stack.service
    assert service.orders == [], f'`{" ".join(argv)}` sent an order for conId {service.sent_conids()}'
    assert service.snapshots == [], f'`{" ".join(argv)}` took a quote for {[c.symbol for c in service.snapshots]}'
    assert stored(class_share_stack.db, 'us_watch') == [], f'`{" ".join(argv)}` stored a row'
    assert ProposalStore(class_share_stack.db).query() == [], f'`{" ".join(argv)}` stored a proposal'
    assert 'Could not resolve' in out and 'BRK B' not in out and '72063691' not in out, out
    assert set(service.asked_of_ib()) == {('BRK', 'STK', '', '')}


@pytest.mark.parametrize('argv', [
    ('resolve', 'GOOG'),
    ('buy', 'GOOG', '--market', '--quantity', '140'),
    ('sell', 'GOOG', '--limit', '41.37', '--quantity', '140'),
    ('snapshot', 'GOOG', '--source', 'ib'),
    ('universe', 'add', 'us_watch', 'GOOG'),
    ('propose', 'GOOG', 'BUY', '--market', '--quantity', '140'),
], ids=lambda argv: ' '.join(argv[:2]))
def test_a_dispatched_command_for_a_listing_is_for_that_listing_not_the_stored_ticker_it_starts(
        class_share_stack, capsys, argv):
    """GOOGL is stored, GOOG is not, and IB lists both. Each command does what it does to GOOG
    - conId 208813720: that is the row shown, the order sent, the quote taken, the row filed
    in the universe, the conId pinned in the proposal - and nothing to the stored GOOGL, which
    the answer never shows. (`universe add` stores the first row `resolve` gives it, with no
    check of its own: a catalogue that answered GOOG with its GOOGL row would file GOOGL in
    the watchlist as the answer to GOOG.)"""
    out = run_cli(class_share_stack.sdk, capsys, *argv)
    service, db = class_share_stack.service, class_share_stack.db
    proposals = ProposalStore(db).query()
    assert 'GOOGL' not in out and '208813719' not in out, out
    assert service.sent_conids() == ([208813720] if argv[0] in ('buy', 'sell') else [])
    assert [(c.conId, c.symbol) for c in service.snapshots] == (
        [(208813720, 'GOOG')] if argv[0] in ('snapshot', 'propose') else [])
    assert stored(db, 'us_watch') == ([definition(**GOOG)] if argv[0] == 'universe' else [])
    assert [(p.symbol, p.metadata.get('con_id')) for p in proposals] == (
        [('GOOG', 208813720)] if argv[0] == 'propose' else [])
    if argv[0] == 'resolve':
        assert '208813720' in out and 'GOOG' in out
    assert stored(db, 'watch') == [definition(**BRK_B), definition(**GOOGL), definition(**AMD)]


# ... and with a DOT where the space is: `BA` beside a stored or a held `BA.`, `RCI` beside `RCI.B`.

@pytest.mark.parametrize('held,typed,meant', [
    (BAE_SYSTEMS, 'BA', BOEING), (BAE_SYSTEMS, 'BA', None), (ROGERS_B, 'RCI', ROGERS_NYSE), (ROGERS_B, 'RCI', None),
    (BT_GROUP, 'BT', None), (BT_GROUP, 'A', None), (ROGERS_B, 'B', None)],
    ids=['BA beside a stored BA., IB lists Boeing', 'BA beside a stored BA., IB lists no BA',
         'RCI beside a stored RCI.B, IB lists the New York RCI', 'RCI beside a stored RCI.B, IB lists no RCI',
         'BT beside a stored BT.A', 'A beside a stored BT.A', 'B beside a stored RCI.B'])
def test_the_text_before_the_dot_of_a_stored_ticker_is_the_listing_typed_or_nothing(db, held, typed, meant):
    """The catalogue holds the ticker with the dot - `BA.`, BAE Systems; `RCI.B`; `BT.A` - and
    the text typed is what stands before its dot, or after it. IB lists the dotted tickers and,
    where the case says so, the instrument whose WHOLE ticker the text is: Boeing as `BA`,
    Rogers' New York listing as `RCI`.

    The running service has answered the dotted ticker on its exchange and remembers it. For
    the text typed it has no row - bare, as a stock, or on an exchange the dotted ticker
    answers on. Where IB lists the text, the SDK resolves it to THAT listing and each order - a
    buy by quantity, a sell by amount - goes out for that conId and carries the text typed:
    `buy BA` beside a stored `BA.` is an order for Boeing, 4762, and never one for BAE Systems.
    Where IB lists none, the SDK resolves nothing, each order is refused and none reaches the
    order RPC. IB is asked for the text as typed, never for the stored neighbour; and the
    dotted ticker, typed whole on its exchange, is still itself."""
    typed_beside_the_one_stored_ticker(db, listings(*DOTTED, AMD, *([meant] if meant else [])), held, typed, meant,
                                       exchange=held['primary'])


def refused(order):
    """What an order was refused with - the text of the ValueError - or None when it was not refused."""
    try:
        order()
    except ValueError as refusal:
        return str(refusal)
    return None


def typed_beside_the_one_stored_ticker(db, ib, held, typed, meant, exchange=''):
    """What trader_service, the SDK and the order RPC make of the text ``typed`` where ``held`` is
    the one stored ticker near it: no row from the service - bare, as a stock, on each exchange
    the stored row answers on; the listing ``meant`` from IB and two orders for it, or (None)
    nothing resolved and three refused orders; IB asked for the text as typed and nothing else;
    and the stored ticker, typed whole (with ``exchange`` where its ticker needs one), still
    itself - answered and remembered before the text is typed, and ordered after."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**held), definition(**AMD)]))
    service = Service(accessor, ib=ib)
    sdk = sdk_for(service)
    whole, beside = held['symbol'], f'beside a stored {held["symbol"]}'
    assert sdk.resolve(whole, exchange=exchange) == [definition(**held)] and service.ib_requests == []   # remembered
    for hints in [{}, {'sec_type': 'STK'}] + [{'exchange': own, 'sec_type': 'STK'} for own in venues_of(held)]:
        answer = service.resolve_symbol(typed, **hints)
        assert answer == [], (
            f'trader_service answered {typed} {hints} {beside} with {[(row.conId, row.symbol) for row in answer]}')
    resolved = sdk.resolve(typed)
    assert resolved == ([definition(**meant)] if meant else []), (
        f'the SDK resolved {typed} {beside} to {[(row.conId, row.symbol) for row in resolved]}')
    if meant:
        sdk.buy(typed, quantity=140, market=True)
        sdk.sell(typed, amount=5250.0, limit_price=41.37)
        assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
            (meant['con_id'], typed)] * 2, f'an order typed as {typed} {beside} went out for {service.sent_conids()}'
    else:
        for order in (lambda: sdk.buy(typed, quantity=140, market=True),
                      lambda: sdk.sell(typed, quantity=140, market=True),
                      lambda: sdk.buy(typed, amount=5250.0, limit_price=41.37)):
            refusal = refused(order)
            assert service.orders == [], (
                f'an order typed as {typed} {beside} went out for conId {service.sent_conids()}')
            assert refusal == f'Could not resolve symbol: {typed}'
    assert set(service.asked_of_ib()) == {(typed, 'STK', '', '')}
    sdk.sell(whole, quantity=25, market=True, exchange=exchange)
    assert (service.orders[-1]['contract'].conId, service.orders[-1]['contract'].symbol) == (held['con_id'], whole)
    assert set(service.asked_of_ib()) == {(typed, 'STK', '', '')}             # ... and that one from the catalogue


@pytest.mark.parametrize('first,second', [(BOEING, BAE_SYSTEMS), (BAE_SYSTEMS, BOEING), (ROGERS_NYSE, ROGERS_B),
                                          (ROGERS_B, ROGERS_NYSE), (BCE, BCE_PR_A), (BCE_PR_A, BCE)],
                         ids=lambda row: row['symbol'])
def test_a_ticker_and_the_same_text_with_a_dot_are_each_traded_as_themselves(db, first, second):
    """`BA` and `BA.` both stored - Boeing and BAE Systems - and `RCI` beside `RCI.B`, in the
    order named. For trader_service and for the SDK the text without the dot is its own one row
    - not two candidates, and not the dotted row because that one was stored first - and the
    dotted ticker, on its exchange, is its own. Neither is found on the exchange only the other
    is listed on. Each order goes out for its own conId and IB is not asked. (The dotted ticker
    is typed with its exchange: typed bare beside a stored `BA`, `BA.` is the defect
    NEW-WP-27-1 names.) And the same for `BCE` beside `BCE.PR.A`, a preferred share of the same
    company whose ticker has two dots (typed bare, that one is the defect NEW-WP-27-2 names)."""
    plain, dotted = (first, second) if '.' in second['symbol'] else (second, first)
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**first), definition(**second)]))
    service = Service(accessor, ib=listings(first, second))
    sdk = sdk_for(service)
    text, with_dot, venue = plain['symbol'], dotted['symbol'], dotted['primary']
    for answer in (service.resolve_symbol(text), service.resolve_symbol(text, sec_type='STK'), sdk.resolve(text)):
        assert answer == [definition(**plain)], (
            f'{text} was answered with {[(row.conId, row.symbol) for row in answer]}')
    for answer in (service.resolve_symbol(with_dot, exchange=venue), sdk.resolve(with_dot, exchange=venue)):
        assert answer == [definition(**dotted)], (
            f'{with_dot} on {venue} was answered with {[(row.conId, row.symbol) for row in answer]}')
    assert service.resolve_symbol(text, exchange=venue, sec_type='STK') == [], f'{text} was found on {venue}'
    assert service.resolve_symbol(with_dot, exchange=plain['primary'], sec_type='STK') == [], (
        f'{with_dot} was found on {plain["primary"]}')
    sdk.buy(text, quantity=140, market=True)
    sdk.sell(with_dot, quantity=25, market=True, exchange=venue)
    assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
        (plain['con_id'], text), (dotted['con_id'], with_dot)]
    assert service.ib_requests == []


@pytest.mark.parametrize('held,typed,meant', [
    (MAERSK_B, 'MAERSK', None), (ALIV_SDB, 'ALIV', None), (BCE_PR_A, 'BCE', BCE), (BCE_PR_A, 'BCE', None),
    (BCE_PR_A, 'BCE.PR', None), (BCE_PR_A, 'PR', None), (MAERSK_B, 'B', None), (ALIV_SDB, 'SDB', None)],
    ids=['MAERSK beside a stored MAERSK.B', 'ALIV beside a stored ALIV.SDB',
         'BCE beside a stored BCE.PR.A, IB lists the New York BCE', 'BCE beside a stored BCE.PR.A, IB lists no BCE',
         'BCE.PR beside a stored BCE.PR.A', 'PR beside a stored BCE.PR.A', 'B beside a stored MAERSK.B',
         'SDB beside a stored ALIV.SDB'])
def test_the_text_before_a_dot_of_a_longer_stored_ticker_is_the_listing_typed_or_nothing(db, held, typed, meant):
    """The same on the order path for a dotted ticker that is longer than `BA.`, `BT.A` and `RCI.B` on one
    count: the catalogue holds `MAERSK.B` (six characters before the dot), `ALIV.SDB` (three after it) or
    `BCE.PR.A` (two dots), and the text typed is what stands before its dot - before the first, and for
    `BCE.PR.A` also before the last - between its dots, or after one. IB lists the three dotted tickers and,
    where the case says so, the New York listing whose WHOLE ticker `BCE` is.

    The running service has answered the dotted ticker on its exchange and remembers it. For the text typed
    it has no row - bare, as a stock, or on an exchange the dotted ticker answers on. Where IB lists the text
    (`BCE`), the SDK resolves it to THAT listing and each order goes out for that conId and carries the text
    typed: `buy BCE` beside a stored `BCE.PR.A` is an order for the common stock, never one for the preferred
    share. Where IB lists none, the SDK resolves nothing, each order is refused and none reaches the order RPC:
    `buy MAERSK` is not an order for `MAERSK.B`. IB is asked for the text as typed, never for the stored
    neighbour; and the dotted ticker, typed whole on its exchange, is still itself."""
    typed_beside_the_one_stored_ticker(db, listings(*LONGER_DOTTED, AMD, *([meant] if meant else [])), held, typed,
                                       meant, exchange=held['primary'])


# Typed WITH the dotted ticker's exchange. Above, the text before a dot is typed bare on the order path, and
# with the exchange only at the accessor and at trader_service - where it finds no row. What happens next is
# the SDK's: an SDK that, finding no `BA` on LSE, asks the catalogue for `BA.` there - BAE Systems, the one row
# LSE leaves - and sends the order for it passes every test that types the text bare.

BEFORE_A_DOT = [(BAE_SYSTEMS, 'BA'), (BT_GROUP, 'BT'), (ROGERS_B, 'RCI'), (MAERSK_B, 'MAERSK'), (ALIV_SDB, 'ALIV'),
                (BCE_PR_A, 'BCE'), (BCE_PR_A, 'BCE.PR')]
BEFORE_A_DOT_IDS = [f'{typed} on {held["primary"]} beside {held["symbol"]}' for held, typed in BEFORE_A_DOT]


def hints_of(held: dict) -> list:
    """The three ways a text is typed with what is the dotted ticker's own: on its listing exchange, on that
    exchange in its currency, and in its currency alone."""
    exchange, currency = held['primary'], held['currency']
    return [{'exchange': exchange}, {'exchange': exchange, 'currency': currency}, {'currency': currency}]


def test_the_texts_typed_on_a_dotted_tickers_exchange_are_the_texts_before_its_dots():
    """What the exchange-stated tests can ask is decided by this list, so it is pinned: the text before the dot
    of each of the six dotted tickers, typed on the exchange that ticker is LISTED on - LSE, LSE and TSE for
    `BA.`, `BT.A` and `RCI.B` - and for the ticker with two dots also the text before its last dot."""
    assert BEFORE_A_DOT_IDS == [
        'BA on LSE beside BA.', 'BT on LSE beside BT.A', 'RCI on TSE beside RCI.B', 'MAERSK on CSE beside MAERSK.B',
        'ALIV on SFB beside ALIV.SDB', 'BCE on TSE beside BCE.PR.A', 'BCE.PR on TSE beside BCE.PR.A']
    assert {held['symbol'] for held, _ in BEFORE_A_DOT} == {spec['symbol'] for spec in (*DOTTED, *LONGER_DOTTED)}
    for held, typed in BEFORE_A_DOT:
        assert typed in stems(held['symbol']) and held['primary'] in venues_of(held)
    assert hints_of(BAE_SYSTEMS) == [{'exchange': 'LSE'}, {'exchange': 'LSE', 'currency': 'GBP'}, {'currency': 'GBP'}]
    # ... where IB lists no instrument of that name: Boeing and the New York listings of Rogers and BCE are on
    # other exchanges and in another currency
    for spec in (BOEING, ROGERS_NYSE, BCE):
        assert not set(venues_of(spec)) & {held['primary'] for held, _ in BEFORE_A_DOT}
        assert spec['currency'] not in {held['currency'] for held, _ in BEFORE_A_DOT}


@pytest.mark.parametrize('held,typed', BEFORE_A_DOT, ids=BEFORE_A_DOT_IDS)
def test_the_text_before_a_dot_typed_on_the_dotted_tickers_exchange_is_not_ordered_as_that_ticker(db, held, typed):
    """Stating an exchange narrows a question; it does not turn the text before a dot into the dotted ticker.
    `BA.`, `BT.A`, `RCI.B`, `MAERSK.B`, `ALIV.SDB` and `BCE.PR.A` are stored. IB lists them, and Boeing as
    `BA`, Rogers' New York listing as `RCI` and BCE's as `BCE` - none of them on the dotted ticker's exchange
    or in its currency. The text before the dot is typed WITH what is the dotted ticker's own - `BA` on LSE,
    `BT` on LSE, `RCI` on TSE, `MAERSK` on CSE, `ALIV` on SFB, `BCE` and `BCE.PR` on TSE: on that exchange, on
    that exchange in its currency, and in its currency alone - so that the stored neighbour is the one row the
    hint leaves.

    The running service has answered the dotted ticker on its exchange and remembers it. For the text typed,
    each of the three ways: trader_service has no row; the SDK resolves nothing; a buy by quantity, a sell by
    quantity and a buy by amount are each refused, and nothing reaches the order RPC; and IB is asked for the
    text as typed, on the exchange and in the currency typed, and for nothing else - not for the text with a
    dot after it, and not for the stored ticker. (An SDK that, finding no `BA` on LSE, asks the catalogue for
    `BA.` there resolves BAE Systems and sends the order for it: with the exchange stated the stored row
    passes the SDK's own listing check, which looks at the venue and never at the symbol.) The dotted ticker,
    typed whole on its exchange, is still itself and is ordered from the catalogue."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**spec) for spec in (*DOTTED, *LONGER_DOTTED)] + [definition(**AMD)]))
    whole, beside = held['symbol'], f'beside a stored {held["symbol"]}'
    for hints in hints_of(held):
        service = Service(accessor, ib=listings(*DOTTED, *LONGER_DOTTED, AMD, BOEING, ROGERS_NYSE, BCE))
        sdk = sdk_for(service)
        assert sdk.resolve(whole, exchange=held['primary']) == [definition(**held)]
        assert service.ib_requests == []                           # ... from the catalogue, and remembered
        exchange, currency = hints.get('exchange', ''), hints.get('currency', '')
        served = service.resolve_symbol(typed, exchange=exchange, sec_type='STK')
        assert served == [], (
            f'trader_service answered {typed} {hints} {beside} with {[(row.conId, row.symbol) for row in served]}')
        resolved = sdk.resolve(typed, **hints)
        assert resolved == [], (
            f'the SDK resolved {typed} {hints} {beside} to {[(row.conId, row.symbol) for row in resolved]}')
        for order in (lambda: sdk.buy(typed, quantity=140, market=True, **hints),
                      lambda: sdk.sell(typed, quantity=140, market=True, **hints),
                      lambda: sdk.buy(typed, amount=5250.0, limit_price=41.37, **hints)):
            refusal = refused(order)
            assert service.orders == [], (
                f'an order typed as {typed} {hints} {beside} went out for conId {service.sent_conids()}')
            assert refusal == f'Could not resolve symbol: {typed}'
        assert set(service.asked_of_ib()) == {(typed, 'STK', exchange, currency)}, (
            f'{typed} {hints} {beside}: IB was asked {service.asked_of_ib()}')
        sdk.sell(whole, quantity=25, market=True, exchange=held['primary'])
        assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
            (held['con_id'], whole)]
        assert set(service.asked_of_ib()) == {(typed, 'STK', exchange, currency)}   # ... that one from the catalogue
        assert set(service.local_questions) == {(whole, held['primary'], '', 'STK'), (typed, exchange, '', 'STK')}, (
            f'{typed} {hints} {beside}: the catalogue was asked {sorted(set(service.local_questions))} - not only '
            f'for the two texts typed')


ON_THE_ROUTE = [(ROGERS_B, 'RCI', ROGERS_NYSE), (BCE_PR_A, 'BCE', BCE), (BCE_PR_A, 'BCE.PR', None)]


@pytest.mark.parametrize('held,typed,meant', ON_THE_ROUTE,
                         ids=[f'{typed} on SMART beside {held["symbol"]}' for held, typed, _ in ON_THE_ROUTE])
def test_the_text_before_a_dot_typed_on_the_dotted_tickers_route_is_the_listing_ib_has_there_or_nothing(db, held,
                                                                                                        typed, meant):
    """... and typed on the dotted ticker's ROUTE. `RCI.B` and `BCE.PR.A` are routed through SMART and listed
    in Toronto, so SMART too is an exchange the stored row answers on - and there IB does list something under
    the text before the dot: the New York `RCI`, the New York `BCE`. `RCI --exchange SMART` beside a stored
    `RCI.B` is that New York listing, from IB: trader_service has no row for it, the SDK resolves the listing
    IB has, and the order goes out for ITS conId and carries the text typed - never for the class B share,
    which is the one stored row SMART leaves. `BCE --exchange SMART` likewise; `BCE.PR --exchange SMART`, which
    IB does not list, is refused and nothing is sent. The catalogue and IB are asked for the text as typed, on
    SMART, and for nothing else."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**spec) for spec in (*DOTTED, *LONGER_DOTTED)] + [definition(**AMD)]))
    service = Service(accessor, ib=listings(*DOTTED, *LONGER_DOTTED, AMD, BOEING, ROGERS_NYSE, BCE))
    sdk = sdk_for(service)
    whole, route, beside = held['symbol'], held['exchange'], f'beside a stored {held["symbol"]}'
    assert route == 'SMART' != held['primary'] and venues_of(held) == ['SMART', held['primary']]
    assert sdk.resolve(whole, exchange=route) == [definition(**held)] and service.ib_requests == []   # remembered
    served = service.resolve_symbol(typed, exchange=route, sec_type='STK')
    assert served == [], (
        f'trader_service answered {typed} on SMART {beside} with {[(row.conId, row.symbol) for row in served]}')
    resolved = sdk.resolve(typed, exchange=route)
    assert resolved == ([definition(**meant)] if meant else []), (
        f'the SDK resolved {typed} on SMART {beside} to {[(row.conId, row.symbol) for row in resolved]}')
    refusal = refused(lambda: sdk.buy(typed, quantity=140, market=True, exchange=route))
    sent = [(order['contract'].conId, order['contract'].symbol) for order in service.orders]
    assert sent == ([(meant['con_id'], typed)] if meant else []), (
        f'`buy {typed} --exchange SMART` {beside} sent an order for {sent}')
    assert refusal == (None if meant else f'Could not resolve symbol: {typed}')
    assert set(service.asked_of_ib()) == {(typed, 'STK', route, '')}, f'IB was asked {service.asked_of_ib()}'
    assert set(service.local_questions) == {(whole, route, '', 'STK'), (typed, route, '', 'STK')}, (
        f'the catalogue was asked {sorted(set(service.local_questions))} - not only for the two texts typed')


@pytest.mark.parametrize('stored_too', [False, True],
                         ids=['the dotted tickers not stored', 'the dotted tickers stored'])
def test_a_ticker_typed_with_its_dot_and_no_exchange_is_never_ordered_as_the_text_before_the_dot(db, stored_too):
    """The other way round, where the defect NEW-WP-27-1 names is not in play: the catalogue
    holds neither Boeing nor Rogers' New York listing, IB lists both and the two dotted tickers,
    and `BA.` and `RCI.B` are typed with no exchange. Whatever the catalogue makes of a bare text
    with a dot, no order typed as `BA.` goes out for Boeing and none typed as `RCI.B` for the New
    York listing - whether or not the dotted tickers are stored - and IB is asked, if at all,
    for the text as typed, the dot and all: never for `BA`, never for `RCI`. (A refusal is not
    the harm; today's answer is the pin below.)"""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**AMD)] + (
        [definition(**BAE_SYSTEMS), definition(**ROGERS_B)] if stored_too else [])))
    service = Service(accessor, ib=listings(BOEING, BAE_SYSTEMS, ROGERS_NYSE, ROGERS_B, AMD))
    sdk = sdk_for(service)
    for typed in ('BA.', 'RCI.B'):
        for order in (lambda: sdk.buy(typed, quantity=140, market=True),
                      lambda: sdk.sell(typed, amount=5250.0, limit_price=41.37)):
            try:
                order()
            except ValueError:
                pass
    assert {(order['contract'].conId, order['contract'].symbol) for order in service.orders} <= {
        (BAE_SYSTEMS['con_id'], 'BA.'), (ROGERS_B['con_id'], 'RCI.B')}, (
        f'an order typed with its dot went out for {service.sent_conids()}')
    assert set(service.asked_of_ib()) <= {('BA.', 'STK', '', ''), ('RCI.B', 'STK', '', '')}, service.asked_of_ib()


@pytest.mark.parametrize('stored_too', [False, True],
                         ids=['the dotted tickers not stored', 'the dotted tickers stored'])
def test_today_a_ticker_typed_with_its_dot_and_no_exchange_is_traded_from_ibs_answer(db, stored_too):
    """TODAY, pinned by name beside the statement above (a fix of NEW-WP-27-1 that refuses a bare
    text ending in a dot, or answers it from the catalogue, revises this pin): with no `BA` and no
    `RCI` stored, the catalogue has no row for the bare `BA.` or `RCI.B` - also where it holds
    them - IB is asked for the text as typed, and the order goes out for the dotted listing."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**AMD)] + (
        [definition(**BAE_SYSTEMS), definition(**ROGERS_B)] if stored_too else [])))
    service = Service(accessor, ib=listings(BOEING, BAE_SYSTEMS, ROGERS_NYSE, ROGERS_B, AMD))
    sdk = sdk_for(service)
    assert service.resolve_symbol('BA.') == [] and service.resolve_symbol('RCI.B') == []
    sdk.buy('BA.', quantity=140, market=True)
    sdk.sell('RCI.B', quantity=25, market=True)
    assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
        (BAE_SYSTEMS['con_id'], 'BA.'), (ROGERS_B['con_id'], 'RCI.B')]
    assert set(service.asked_of_ib()) == {('BA.', 'STK', '', ''), ('RCI.B', 'STK', '', '')}


@pytest.mark.parametrize('layout', ['BCE stored', 'BCE and BCE.PR.A stored', 'BCE held'])
def test_a_ticker_with_two_dots_typed_with_no_exchange_is_never_ordered_as_the_ticker_before_its_first_dot(db, layout):
    """The same for a text with TWO dots. `BCE.PR.A` is a preferred share and `BCE` the common stock; IB lists
    both. `BCE` is in the catalogue - alone, or beside the preferred share - or is the one position held and
    remembered. `BCE.PR.A` and `BCE.PR.` are typed with no exchange: a buy by quantity, a sell by amount and a
    stop. Whatever the catalogue makes of a bare text with two dots - today an error about unpacking values,
    the defect NEW-WP-27-2 names; after a fix the preferred share, IB's answer or a refusal that names the text
    - no order typed as `BCE.PR.A` goes out for `BCE`: not from the catalogue row whose ticker stands before
    the first dot, and not from the remembered contract of the held `BCE`. And IB is asked, if at all, for the
    text as typed, never for `BCE` or `BCE.PR`. (A fix of NEW-WP-27-2 that cuts the text at its FIRST dot and
    drops the rest would make it the defect NEW-WP-27-1 names: `buy BCE.PR.A` would buy the common stock.)"""
    ib = listings(BCE, BCE_PR_A, AMD)
    if layout == 'BCE held':
        service, sdk = holding_sdk(accessor_for(db), BCE, ib=ib)
    else:
        accessor = accessor_for(db)
        accessor.update(Universe('watch', [definition(**BCE), definition(**AMD)] + (
            [definition(**BCE_PR_A)] if layout == 'BCE and BCE.PR.A stored' else [])))
        service = ProtectingService(accessor, ib=ib)
        sdk = sdk_for(service)
    for typed in ('BCE.PR.A', 'BCE.PR.'):
        for order in (lambda: sdk.buy(typed, quantity=140, market=True),
                      lambda: sdk.sell(typed, amount=5250.0, limit_price=41.37)):
            try:
                order()
            except ValueError:
                pass                                               # a refusal is not the harm
        sdk.place_protective_order(typed, 'SELL', quantity=140, order_type='STP', aux_price=37.25)
    sent = [(order['contract'].conId, order['contract'].symbol) for order in service.orders]
    assert set(sent) <= {(BCE_PR_A['con_id'], 'BCE.PR.A')}, f'an order typed with two dots went out for {sent}'
    assert set(service.asked_of_ib()) <= {('BCE.PR.A', 'STK', '', ''), ('BCE.PR.', 'STK', '', '')}, (
        f'IB was asked {service.asked_of_ib()}')


# NEW-WP-27-2 / BUG-131, repaired: `buy BCE.PR.A` with no exchange is refused by name (it died in the
# TICKER.EXCHANGE split with "too many values to unpack (expected 2)"); with the exchange stated it is placed.
@pytest.mark.parametrize('stored_too', [False, True], ids=['BCE.PR.A not stored', 'BCE.PR.A stored'])
def test_an_order_for_a_ticker_with_two_dots_and_no_exchange_is_placed_or_refused_by_name(db, stored_too):
    """NEW-WP-27-2 where it costs most: on the order path, for a ticker that HAS two dots. IB lists the
    preferred share `BCE.PR.A`; the catalogue holds it, or does not. `buy BCE.PR.A --market --quantity 140`,
    typed as IB writes the ticker and with no exchange, is an order for that share - from the catalogue's row
    or from IB's answer - or it is refused in words that name the text typed. It is not an error about
    unpacking values, which is what the SDK raises and the command shows today: a ticker with two dots cannot
    be bought, sold or resolved unless its exchange is typed as well."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**AMD)] + ([definition(**BCE_PR_A)] if stored_too else [])))
    service = Service(accessor, ib=listings(BCE_PR_A, BCE, AMD))
    sdk = sdk_for(service)
    try:
        sdk.buy('BCE.PR.A', quantity=140, market=True)
    except ValueError as refusal:
        assert 'BCE.PR.A' in str(refusal), f'`buy BCE.PR.A` was refused with: {refusal}'
    assert set(service.sent_conids()) <= {BCE_PR_A['con_id']}


@pytest.mark.parametrize('held,typed,meant', [
    (BAE_SYSTEMS, 'BA', BOEING), (ROGERS_B, 'RCI', ROGERS_NYSE), (BT_GROUP, 'BT', None), (BT_GROUP, 'A', None),
    (BOEING, 'BA.', BAE_SYSTEMS), (ROGERS_NYSE, 'RCI.B', ROGERS_B)],
    ids=['BA beside a held BA.', 'RCI beside a held RCI.B', 'BT beside a held BT.A', 'A beside a held BT.A',
         'BA. beside a held BA', 'RCI.B beside a held RCI'])
def test_the_contract_of_a_held_position_is_not_used_for_its_ticker_without_or_with_a_dot(db, held, typed, meant):
    """The SDK's memory of the positions it has shown (``portfolio()`` keeps each holding's
    contract by ticker), asked the same way: it names a position by its WHOLE ticker, the dot
    and all. The catalogue is empty and one position is held and remembered.
      - `buy BA` beside a held `BA.` is an order for Boeing, from IB - never one for the held BAE
        Systems, traded from the remembered contract; `buy RCI` beside a held `RCI.B` is Rogers
        in New York; `buy BT` and `buy A` beside a held `BT.A` are refused and nothing is sent.
      - The other way round: `buy BA.` beside a held `BA` is BAE Systems and `buy RCI.B` beside
        a held `RCI` the class B share - a held ticker is not the text without ITS dot either.
    IB is asked for the text as typed. The held ticker, typed whole, is traded from the
    remembered contract without the catalogue or IB being asked again."""
    typed_beside_the_one_held_position(db, listings(BOEING, BAE_SYSTEMS, BT_GROUP, ROGERS_B, ROGERS_NYSE), held,
                                       typed, meant)


def typed_beside_the_one_held_position(db, ib, held, typed, meant):
    """`buy TYPED` where the catalogue is empty and ``held`` is the one position the SDK has shown
    and remembers: an order for the listing ``meant``, from IB - or (None) refused, nothing
    sent - and never one traded from the held position's remembered contract; IB asked for the
    text as typed; and the held ticker, typed whole, traded from that contract with neither the
    catalogue nor IB asked again."""
    service = Service(accessor_for(db), ib=ib)
    sdk = sdk_for(service)
    holding = Contract(conId=held['con_id'], symbol=held['symbol'], secType='STK', exchange=held['primary'],
                       currency=held['currency'])                  # as IB reports a holding: on its listing exchange
    sdk._contract_map[held['symbol']] = sdk._to_contract(holding)   # what portfolio() keeps for the row
    if meant is None:
        refusal = refused(lambda: sdk.buy(typed, quantity=140, market=True))
        assert service.orders == [], (f'`buy {typed}` beside a held {held["symbol"]} was traded from the remembered '
                                      f'contract: an order for conId {service.sent_conids()}')
        assert refusal == f'Could not resolve symbol: {typed}'
    else:
        sdk.buy(typed, quantity=140, market=True)
        assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
            (meant['con_id'], typed)], f'`buy {typed}` beside a held {held["symbol"]} sent {service.sent_conids()}'
    assert set(service.asked_of_ib()) == {(typed, 'STK', '', '')}
    asked_the_catalogue = len(service.local_questions)
    sdk.sell(held['symbol'], quantity=25, market=True)
    assert (service.orders[-1]['contract'].conId, service.orders[-1]['contract'].symbol) == (
        held['con_id'], held['symbol'])
    assert len(service.local_questions) == asked_the_catalogue and set(service.asked_of_ib()) == {
        (typed, 'STK', '', '')}, 'the held ticker was resolved again instead of traded from its remembered contract'


@pytest.mark.parametrize('held,typed,meant', [
    (MAERSK_B, 'MAERSK', None), (ALIV_SDB, 'ALIV', None), (BCE_PR_A, 'BCE', BCE), (BCE_PR_A, 'BCE.PR', None),
    (BCE_PR_A, 'PR', None), (BCE, 'BCE.PR', None)],
    ids=['MAERSK beside a held MAERSK.B', 'ALIV beside a held ALIV.SDB', 'BCE beside a held BCE.PR.A',
         'BCE.PR beside a held BCE.PR.A', 'PR beside a held BCE.PR.A', 'BCE.PR beside a held BCE'])
def test_the_contract_of_a_held_longer_dotted_position_is_not_used_for_the_text_before_a_dot(db, held, typed, meant):
    """The SDK's memory of the positions it has shown, for a held ticker that is longer than `BA.`, `BT.A` and
    `RCI.B` on one count. The catalogue is empty and one position is held and remembered.
      - `buy MAERSK` beside a held `MAERSK.B` - six characters before the dot - and `buy ALIV` beside a held
        `ALIV.SDB` - three after it - are refused and nothing is sent: not an order traded from the remembered
        contract of the class share.
      - Beside a held `BCE.PR.A`, which has two dots: `buy BCE` is the New York listing, from IB; `buy BCE.PR` -
        the text before the last dot - and `buy PR` are refused.
      - The other way round: `buy BCE.PR` beside a held `BCE` is refused too - a held ticker is not the text
        before a dot of the text typed.
    IB is asked for the text as typed. The held ticker, typed whole, is traded from the remembered contract
    without the catalogue or IB being asked again."""
    typed_beside_the_one_held_position(db, listings(*LONGER_DOTTED, BCE), held, typed, meant)


# ... and one character past the pool's seven: `SCHW PR` beside a stored or a held `SCHW PRD`.

@pytest.mark.parametrize('held,typed,meant', [
    (SCHW_PRD, 'SCHW PR', None), (SCHW_PRD, 'CHW PRD', None), (SCHW_PRD, 'SCHW PRJ', SCHW_PRJ),
    (SCHW_PRD, 'SCHW', SCHW), (SCHW, 'SCHW PRD', SCHW_PRD), (SCHW_PRJ, 'SCHW PRD', SCHW_PRD)],
    ids=['SCHW PR beside a stored SCHW PRD', 'CHW PRD beside a stored SCHW PRD', 'SCHW PRJ beside a stored SCHW PRD',
         'SCHW beside a stored SCHW PRD', 'SCHW PRD beside a stored SCHW', 'SCHW PRD beside a stored SCHW PRJ'])
def test_seven_of_the_eight_characters_of_a_stored_ticker_are_the_listing_typed_or_nothing(db, held, typed, meant):
    """The catalogue holds ONE of Charles Schwab's listings - the preferred `SCHW PRD`, eight
    characters; the other series `SCHW PRJ`; or the common stock - and IB lists all three, and
    no `SCHW PR` or `CHW PRD`. The running service has answered the stored ticker and remembers
    it. For the text typed it has no row: seven of the stored ticker's eight characters, its
    last seven, the other series (seven characters in common), its first word, or the stored
    common stock and a second word. Where IB lists the text, the orders go out for THAT listing
    and carry the text typed; where it lists none (`SCHW PR`, `CHW PRD`) they are refused and
    nothing reaches the order RPC. IB is asked for the text as typed."""
    typed_beside_the_one_stored_ticker(db, listings(SCHW, SCHW_PRD, SCHW_PRJ, AMD), held, typed, meant)


@pytest.mark.parametrize('held,typed,meant', [
    (SCHW_PRD, 'SCHW PR', None), (SCHW_PRD, 'SCHW PRJ', SCHW_PRJ), (SCHW_PRD, 'SCHW', SCHW),
    (SCHW, 'SCHW PRD', SCHW_PRD)],
    ids=['SCHW PR beside a held SCHW PRD', 'SCHW PRJ beside a held SCHW PRD', 'SCHW beside a held SCHW PRD',
         'SCHW PRD beside a held SCHW'])
def test_the_contract_of_a_held_position_is_not_used_for_seven_of_its_eight_characters(db, held, typed, meant):
    """The SDK's memory of the positions it has shown, one character past the pool: beside a
    held `SCHW PRD`, `buy SCHW PR` - seven of its eight characters - is refused and nothing is
    sent; `buy SCHW PRJ` is the other series and `buy SCHW` the common stock, from IB; beside a
    held `SCHW`, `buy SCHW PRD` is the preferred. The held ticker, typed whole, is traded from
    the remembered contract."""
    typed_beside_the_one_held_position(db, listings(SCHW, SCHW_PRD, SCHW_PRJ), held, typed, meant)


class ProtectingService(Service):
    """The harness's service with the one more RPC a protective order goes out through; the
    contract it is handed is recorded beside the orders."""

    def place_standalone_order(self, **kwargs):
        self.orders.append(kwargs)
        return SuccessFail.success(obj=None)


@pytest.mark.parametrize('held,typed,meant', [
    (BAE_SYSTEMS, 'BA', BOEING), (BOEING, 'BA.', BAE_SYSTEMS), (ROGERS_B, 'RCI', ROGERS_NYSE), (BT_GROUP, 'BT', None),
    (BRK_B, 'BRK', None), (GOOGL, 'GOOG', GOOG), (SCHW_PRD, 'SCHW PR', None), (SCHW_PRD, 'SCHW PRJ', SCHW_PRJ),
    (MAERSK_B, 'MAERSK', None), (ALIV_SDB, 'ALIV', None), (BCE_PR_A, 'BCE', BCE), (BCE_PR_A, 'BCE.PR', None)],
    ids=['BA beside a held BA.', 'BA. beside a held BA', 'RCI beside a held RCI.B', 'BT beside a held BT.A',
         'BRK beside a held BRK B', 'GOOG beside a held GOOGL', 'SCHW PR beside a held SCHW PRD',
         'SCHW PRJ beside a held SCHW PRD', 'MAERSK beside a held MAERSK.B', 'ALIV beside a held ALIV.SDB',
         'BCE beside a held BCE.PR.A', 'BCE.PR beside a held BCE.PR.A'])
def test_a_protective_order_is_not_placed_on_the_held_position_a_text_is_only_near(db, held, typed, meant):
    """A stop is the order that must find the RIGHT holding: ``place_protective_order`` (`mmr
    protect`) looks the text up in the same memory of held positions before anything else. One
    position is held and remembered and the catalogue is empty. A stop typed for `BA` beside a
    held `BA.` is handed Boeing's contract, from IB - never BAE Systems' remembered one, which
    would put a stop on the wrong company's shares; and the same for `BA.` beside a held `BA`,
    the first word of a held class share, four of a held ticker's five characters, seven of
    eight, and the other series. Where IB lists no such ticker the stop is not sent and the
    answer says it never was. The held ticker, typed whole, gets its stop on the remembered
    contract. And the same for the text before the dot of a held ticker that is longer than
    those: six characters before the dot of a held `MAERSK.B`, three after the dot of a held
    `ALIV.SDB`, and the text before the first and before the last dot of a held `BCE.PR.A`."""
    service = ProtectingService(accessor_for(db), ib=listings(
        BOEING, BAE_SYSTEMS, BT_GROUP, ROGERS_B, ROGERS_NYSE, BRK_A, BRK_B, GOOGL, GOOG, SCHW, SCHW_PRD, SCHW_PRJ,
        *LONGER_DOTTED, BCE))
    sdk = sdk_for(service)
    holding = Contract(conId=held['con_id'], symbol=held['symbol'], secType='STK', exchange=held['primary'],
                       currency=held['currency'])                  # as IB reports a holding: on its listing exchange
    sdk._contract_map[held['symbol']] = sdk._to_contract(holding)   # what portfolio() keeps for the row
    result = sdk.place_protective_order(typed, 'SELL', quantity=140, order_type='STP', aux_price=37.25)
    if meant is None:
        assert service.orders == [], f'a stop typed for {typed} went out for the held conId {service.sent_conids()}'
        assert not result.is_success() and result.not_submitted and f'Could not resolve symbol {typed}' in result.error
    else:
        assert [(order['contract'].conId, order['contract'].symbol, order['order_type'], order['aux_price'])
                for order in service.orders] == [(meant['con_id'], typed, 'STP', 37.25)], (
            f'a stop typed for {typed} beside a held {held["symbol"]} went out for {service.sent_conids()}')
        assert result.is_success()
    assert set(service.asked_of_ib()) == {(typed, 'STK', '', '')}
    asked_the_catalogue = len(service.local_questions)
    whole = sdk.place_protective_order(held['symbol'], 'SELL', quantity=25, order_type='STP', aux_price=37.25)
    assert whole.is_success()
    assert (service.orders[-1]['contract'].conId, service.orders[-1]['contract'].symbol,
            service.orders[-1]['quantity']) == (held['con_id'], held['symbol'], 25)
    assert len(service.local_questions) == asked_the_catalogue and set(service.asked_of_ib()) == {
        (typed, 'STK', '', '')}, 'the held ticker was resolved again instead of protected on its remembered contract'


class HoldingService(ProtectingService):
    """... and with the three RPCs `close` reads the held positions through: the account holds
    what it is constructed with, as IB reports a holding - on its listing exchange."""

    def __init__(self, accessor, ib=None, held=()):
        super().__init__(accessor, ib)
        self.held = [(Contract(conId=spec['con_id'], symbol=spec['symbol'], secType='STK', exchange=spec['primary'],
                               currency=spec['currency']), quantity) for spec, quantity in held]

    def get_portfolio_summary(self):
        return [(contract, quantity, 71.25, quantity * 71.25, 69.8, 1.45 * quantity, 0.0, 'DU1234567', 12.5)
                for contract, quantity in self.held]

    def get_positions(self):
        return [('DU1234567', contract, quantity, 69.8) for contract, quantity in self.held]

    def list_strategy_holdings(self, conid=None):
        return []                                                  # no strategy attributes the holding to itself


@pytest.mark.parametrize('held,typed', [
    (BAE_SYSTEMS, 'BA'), (BOEING, 'BA.'), (ROGERS_B, 'RCI'), (BT_GROUP, 'BT'), (BRK_B, 'BRK'), (GOOGL, 'GOOG'),
    (JPM_PRC, 'JPM'), (SCHW_PRD, 'SCHW PR'), (MAERSK_B, 'MAERSK'), (ALIV_SDB, 'ALIV'), (BCE_PR_A, 'BCE'),
    (BCE_PR_A, 'BCE.PR'), (BCE, 'BCE.PR.A')],
    ids=['BA beside a held BA.', 'BA. beside a held BA', 'RCI beside a held RCI.B', 'BT beside a held BT.A',
         'BRK beside a held BRK B', 'GOOG beside a held GOOGL', 'JPM beside a held JPM PRC',
         'SCHW PR beside a held SCHW PRD', 'MAERSK beside a held MAERSK.B', 'ALIV beside a held ALIV.SDB',
         'BCE beside a held BCE.PR.A', 'BCE.PR beside a held BCE.PR.A', 'BCE.PR.A beside a held BCE'])
def test_close_of_a_text_that_is_only_near_a_held_ticker_closes_nothing(db, capsys, held, typed):
    """`close` sells what is HELD, at market, and names the holding by its ticker. 140 shares of
    one instrument and 25 of AMD are held. Typed with a text that is only near the held ticker -
    the text before its dot, the same text with a dot, the first word of a class share or of a
    preferred, four of its five characters, seven of its eight - neither ``close_position`` nor
    `mmr close TEXT --yes` finds an open position, and nothing reaches the order RPC: not a sale
    of the neighbour's 140 shares. Nothing is asked of the catalogue or of IB about it. The held
    ticker, typed whole, is closed: one market SELL of all 140 on the held contract. And the same
    where the held ticker is longer than those: six characters before the dot of a held
    `MAERSK.B`, three after the dot of a held `ALIV.SDB`, the text before the first and before
    the last dot of a held `BCE.PR.A` - and `BCE.PR.A` typed where `BCE` is held."""
    service = HoldingService(accessor_for(db), ib=listings(BOEING, BAE_SYSTEMS, ROGERS_NYSE, GOOG, JPM, SCHW),
                             held=[(held, 140.0), (AMD, 25.0)])
    sdk = sdk_for(service)
    result = sdk.close_position(typed)
    assert service.orders == [], (f'close_position({typed!r}) beside a held {held["symbol"]} sold '
                                  f'{[(order["contract"].symbol, order["quantity"]) for order in service.orders]}')
    assert not result.is_success() and result.error == f'No position for {typed}'
    out = run_cli(sdk, capsys, 'close', typed, '--yes')
    assert service.orders == [], (f'`mmr close {typed} --yes` beside a held {held["symbol"]} sold '
                                  f'{[(order["contract"].symbol, order["quantity"]) for order in service.orders]}')
    assert f'{typed}: no open position' in out, out
    assert service.ib_requests == [] and service.local_questions == []
    run_cli(sdk, capsys, 'close', held['symbol'], '--yes')
    assert [(order['contract'].conId, order['contract'].symbol, order['action'], order['quantity'],
             order['market_order']) for order in service.orders] == [(held['con_id'], held['symbol'], 'SELL', 140.0, True)]
    assert service.ib_requests == [] and service.local_questions == []


@pytest.mark.parametrize('held,typed', [
    (BAE_SYSTEMS, 'BA'), (BOEING, 'BA.'), (ROGERS_B, 'RCI'), (BRK_B, 'BRK'), (GOOGL, 'GOOG'), (SCHW_PRD, 'SCHW PR'),
    (MAERSK_B, 'MAERSK'), (ALIV_SDB, 'ALIV'), (BCE_PR_A, 'BCE'), (BCE_PR_A, 'BCE.PR'), (BCE, 'BCE.PR.A')],
    ids=['BA beside a held BA.', 'BA. beside a held BA', 'RCI beside a held RCI.B', 'BRK beside a held BRK B',
         'GOOG beside a held GOOGL', 'SCHW PR beside a held SCHW PRD', 'MAERSK beside a held MAERSK.B',
         'ALIV beside a held ALIV.SDB', 'BCE beside a held BCE.PR.A', 'BCE.PR beside a held BCE.PR.A',
         'BCE.PR.A beside a held BCE'])
def test_protect_of_a_text_that_is_only_near_a_held_ticker_places_nothing(db, capsys, held, typed):
    """`mmr protect TEXT --stop P` sizes its stop from the holding the text names, and names it by
    its WHOLE ticker as `close` does. 140 shares of one instrument (marked 71.25) and 25 of AMD
    are held: typed with a text that is only near the held ticker, the command finds no open
    position and places nothing - not a stop for 140 shares of the neighbour. Typed whole, it
    places one SELL stop for all 140 at the price given, on the held contract. And the same
    where the held ticker has six characters before its dot, three after it, or two dots."""
    service = HoldingService(accessor_for(db), ib=listings(BOEING, BAE_SYSTEMS, ROGERS_NYSE, GOOG, SCHW),
                             held=[(held, 140.0), (AMD, 25.0)])
    sdk = sdk_for(service)
    out = run_cli(sdk, capsys, 'protect', typed, '--stop', '64.5')
    assert service.orders == [], (f'`mmr protect {typed} --stop 64.5` beside a held {held["symbol"]} placed '
                                  f'{[(order["contract"].symbol, order["quantity"]) for order in service.orders]}')
    assert f'{typed}: no open position found' in out, out
    assert service.ib_requests == [] and service.local_questions == []
    run_cli(sdk, capsys, 'protect', held['symbol'], '--stop', '64.5')
    assert [(order['contract'].conId, order['contract'].symbol, order['action'], order['quantity'],
             order['order_type'], order['aux_price']) for order in service.orders] == [
        (held['con_id'], held['symbol'], 'SELL', 140.0, 'STP', 64.5)]
    # Nothing is asked - but for a holding in pounds the unit its orders are in (pence, for a
    # London share: 2026-12-23), once, by the held conId and with no text to look up.
    in_pounds = held['currency'] == 'GBP'
    assert [(asked.conId, asked.symbol) for asked in service.ib_requests] == [(held['con_id'], '')] * in_pounds
    assert [question[0] for question in service.local_questions] == [held['con_id']] * in_pounds


def holding_sdk(accessor, held, ib=None):
    """The real SDK over an account that holds 140 shares of ``held`` and 25 of AMD, after ``portfolio()`` has
    shown them: that call is the WRITER of the SDK's memory of held positions, and it keeps each holding's
    contract under the holding's whole ticker and under no other name - which is asserted here, for every
    test that starts from it. The catalogue is the ``accessor``'s (empty, in the tests that use this); IB
    lists what ``ib`` says, nothing by default."""
    service = HoldingService(accessor, ib=ib, held=[(held, 140.0), (AMD, 25.0)])
    sdk = sdk_for(service)
    shown = sdk.portfolio()
    assert sorted(shown['symbol']) == sorted([held['symbol'], 'AMD'])
    assert sorted(sdk._contract_map) == sorted([held['symbol'], 'AMD']), (
        f'portfolio() remembered the held {held["symbol"]} under {sorted(sdk._contract_map)}')
    remembered = sdk._contract_map[held['symbol']]
    assert (remembered.conId, remembered.symbol, remembered.exchange, remembered.currency) == (
        held['con_id'], held['symbol'], held['primary'], held['currency'])
    assert service.ib_requests == [] and service.local_questions == []
    return service, sdk


@pytest.mark.parametrize('held,typed', BEFORE_A_DOT, ids=BEFORE_A_DOT_IDS)
def test_the_contract_of_a_held_dotted_position_is_not_used_for_the_text_before_its_dot_on_its_exchange(db, held,
                                                                                                         typed):
    """The SDK's memory of the positions it has shown, asked WITH what is the held ticker's own. 140 shares of
    a dotted ticker - `BA.`, `BT.A`, `RCI.B`, `MAERSK.B`, `ALIV.SDB` or `BCE.PR.A` - are held on its listing
    exchange and remembered, by ``portfolio()``. The catalogue is empty; IB lists the six, Boeing, and the New
    York listings of Rogers and of BCE. The text before the dot is typed on the exchange the position is held
    on, on that exchange in the position's currency, and in that currency alone - each a hint the remembered
    contract satisfies: the SDK's check of a remembered contract looks at the venue, the currency and the
    security type, and never at the symbol.

    Each way, `buy TEXT` is refused and nothing reaches the order RPC: `buy BA --exchange LSE` beside a held
    `BA.` is not an order for BAE Systems, traded from the remembered contract. Nor is a stop placed for the
    text on the held position (``place_protective_order``, which reads the same memory): it is not sent, and
    the answer says it never was. IB is asked for the text as typed, on the exchange and in the currency
    typed, and for nothing else. The held ticker, typed whole on its exchange and in its currency, is traded
    from the remembered contract, and neither the catalogue nor IB is asked about it."""
    service, sdk = holding_sdk(accessor_for(db), held, ib=listings(*DOTTED, *LONGER_DOTTED, BOEING, ROGERS_NYSE, BCE))
    beside = f'beside a held {held["symbol"]}'
    for hints in hints_of(held):
        already = len(service.ib_requests)
        refusal = refused(lambda: sdk.buy(typed, quantity=140, market=True, **hints))
        assert service.orders == [], (f'`buy {typed}` {hints} {beside} was traded from the remembered contract: an '
                                      f'order for conId {service.sent_conids()}')
        assert refusal == f'Could not resolve symbol: {typed}'
        stop = sdk.place_protective_order(typed, 'SELL', quantity=140, order_type='STP', aux_price=37.25, **hints)
        assert service.orders == [], (f'a stop typed for {typed} {hints} {beside} was placed on the remembered '
                                      f'contract: conId {service.sent_conids()}')
        assert not stop.is_success() and stop.not_submitted and f'Could not resolve symbol {typed}' in stop.error
        assert set(service.asked_of_ib()[already:]) == {
            (typed, 'STK', hints.get('exchange', ''), hints.get('currency', ''))}, (
            f'{typed} {hints} {beside}: IB was asked {service.asked_of_ib()[already:]}')
    assert set(service.local_questions) == {
        (typed, hints.get('exchange', ''), '', 'STK') for hints in hints_of(held)}, (
        f'{typed} {beside}: the catalogue was asked {sorted(set(service.local_questions))} - not only for the text '
        f'typed')
    asked_the_catalogue, asked_ib = len(service.local_questions), len(service.ib_requests)
    sdk.sell(held['symbol'], quantity=25, market=True, exchange=held['primary'], currency=held['currency'])
    whole = sdk.place_protective_order(held['symbol'], 'SELL', quantity=25, order_type='STP', aux_price=37.25,
                                       exchange=held['primary'])
    assert whole.is_success()
    assert [(order['contract'].conId, order['contract'].symbol, order['quantity']) for order in service.orders] == [
        (held['con_id'], held['symbol'], 25)] * 2
    assert (len(service.local_questions), len(service.ib_requests)) == (asked_the_catalogue, asked_ib), (
        'the held ticker was resolved again instead of traded from its remembered contract')


@pytest.mark.parametrize('held,typed', [(BAE_SYSTEMS, 'BA'), (ROGERS_B, 'RCI'), (BCE_PR_A, 'BCE')],
                         ids=['BA beside a held BA.', 'RCI beside a held RCI.B', 'BCE beside a held BCE.PR.A'])
def test_a_dispatched_order_for_the_text_before_a_dot_is_not_traded_from_the_held_dotted_position(db, capsys,
                                                                                                 monkeypatch, held,
                                                                                                 typed):
    """Through the real parser and dispatch, after ``portfolio()`` has shown the holding (in the REPL: after
    `portfolio`). 140 shares of `BA.` - or of `RCI.B`, or of `BCE.PR.A` - are held on its listing exchange,
    and IB lists no ticker that is the text before the dot there. `buy TEXT --market --quantity 140 --exchange
    X`, `sell TEXT --limit 41.37 --quantity 140 --exchange X` and `protect TEXT --stop 64.5 --quantity 140
    --exchange X --force`, with X the exchange the position is held on, send nothing: each says it could not
    resolve the text. (The stop is given a quantity and `--force`, so that it stops neither at "no open
    position" nor at "no market price to check the stop against" and reaches the SDK's memory.) None is
    traded from the remembered contract of the held position, which the answer never shows. The same three
    commands for the held ticker, typed whole, go out on the held contract."""
    catalogue_config(monkeypatch, db)
    service, sdk = holding_sdk(accessor_for(db), held, ib=listings(*DOTTED, *LONGER_DOTTED, AMD))
    exchange, whole = held['primary'], held['symbol']
    for argv in (('buy', typed, '--market', '--quantity', '140', '--exchange', exchange),
                 ('sell', typed, '--limit', '41.37', '--quantity', '140', '--exchange', exchange),
                 ('protect', typed, '--stop', '64.5', '--quantity', '140', '--exchange', exchange, '--force')):
        out = run_cli(sdk, capsys, *argv)
        assert service.orders == [], (f'`{" ".join(argv)}` beside a held {whole} was traded from the remembered '
                                      f'contract: conId {service.sent_conids()}')
        assert f'Could not resolve symbol: {typed}' in out and whole not in out and str(held['con_id']) not in out, out
    assert set(service.asked_of_ib()) == {(typed, 'STK', exchange, '')}
    for argv in (('buy', whole, '--market', '--quantity', '25', '--exchange', exchange),
                 ('sell', whole, '--limit', '41.37', '--quantity', '25', '--exchange', exchange),
                 ('protect', whole, '--stop', '64.5', '--quantity', '25', '--exchange', exchange)):
        run_cli(sdk, capsys, *argv)
    assert [(order['contract'].conId, order['contract'].symbol, order['quantity']) for order in service.orders] == [
        (held['con_id'], whole, 25)] * 3
    # (`protect` asks for the unit of a holding in pounds, by its conId and with no text: 2026-12-23.)
    in_pounds = held['currency'] == 'GBP'
    unit = {('', '', '', '')} if in_pounds else set()
    assert set(service.asked_of_ib()) == {(typed, 'STK', exchange, '')} | unit, service.asked_of_ib()
    assert service.local_questions == [(typed, exchange, '', 'STK')] * 3 + [(held['con_id'], '', '', 'STK')] * in_pounds, (
        f'the catalogue was asked {service.local_questions}: only the text as typed, once for each of the three '
        f'commands that typed it, and nothing for the held ticker')


@pytest.fixture
def dotted_stack(db, monkeypatch):
    """`BA.` (BAE Systems), `BT.A` (BT Group), `RCI.B` (Rogers, class B) and AMD in `watch`. IB
    lists those four, Boeing as `BA` and Rogers' New York listing as `RCI` - and no ticker `BT`.
    The real SDK over the real service methods; the CLI's own catalogue handle and the proposal
    store open the same temp database."""
    config = catalogue_config(monkeypatch, db)
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**spec) for spec in DOTTED] + [definition(**AMD)]))
    service = Service(accessor, ib=listings(*DOTTED, AMD, BOEING, ROGERS_NYSE))
    sdk = sdk_for(service)
    sdk._container = SimpleNamespace(config=lambda: config)        # where `propose` would store a proposal
    return SimpleNamespace(db=db, accessor=accessor, service=service, sdk=sdk)


@pytest.mark.parametrize('argv', [
    ('resolve', 'BA'),
    ('buy', 'BA', '--market', '--quantity', '140'),
    ('sell', 'BA', '--limit', '41.37', '--quantity', '140'),
    ('snapshot', 'BA', '--source', 'ib'),
    ('universe', 'add', 'us_watch', 'BA'),
    ('propose', 'BA', 'BUY', '--market', '--quantity', '140'),
], ids=lambda argv: ' '.join(argv[:2]))
def test_a_dispatched_command_for_the_text_before_a_dot_is_for_the_listing_typed(dotted_stack, capsys, argv):
    """Through the real parser and dispatch. `BA.` is stored, `BA` is not, and IB lists both. Each
    command does what it does to Boeing - conId 4762: that is the row shown, the order sent, the
    quote taken, the row filed in the universe, the conId pinned in the proposal - and nothing to
    the stored BAE Systems, which the answer never shows. (`universe add` stores the first row
    `resolve` gives it: a catalogue that answered `BA` with its `BA.` row would file BAE Systems
    in a US watchlist as the answer to Boeing.)"""
    out = run_cli(dotted_stack.sdk, capsys, *argv)
    service, db = dotted_stack.service, dotted_stack.db
    proposals = ProposalStore(db).query()
    command = f'`{" ".join(argv)}` beside a stored BA.'
    assert 'BA.' not in out and '29609134' not in out, out
    assert service.sent_conids() == ([4762] if argv[0] in ('buy', 'sell') else []), (
        f'{command} sent an order for conId {service.sent_conids()}')
    assert [(c.conId, c.symbol) for c in service.snapshots] == (
        [(4762, 'BA')] if argv[0] in ('snapshot', 'propose') else []), (
        f'{command} took a quote for {[(c.conId, c.symbol) for c in service.snapshots]}')
    assert stored(db, 'us_watch') == ([definition(**BOEING)] if argv[0] == 'universe' else []), (
        f'{command} stored {stored_ids(db, "us_watch")}')
    assert [(p.symbol, p.metadata.get('con_id')) for p in proposals] == (
        [('BA', 4762)] if argv[0] == 'propose' else []), (
        f'{command} proposed {[(p.symbol, p.metadata.get("con_id")) for p in proposals]}')
    if argv[0] == 'resolve':
        assert '4762' in out
    assert set(service.asked_of_ib()) == {('BA', 'STK', '', '')}
    assert stored(db, 'watch') == [definition(**spec) for spec in DOTTED] + [definition(**AMD)]


@pytest.mark.parametrize('argv', [
    ('resolve', 'BT'),
    ('buy', 'BT', '--market', '--quantity', '140'),
    ('sell', 'BT', '--limit', '41.37', '--quantity', '140'),
    ('snapshot', 'BT', '--source', 'ib'),
    ('universe', 'add', 'us_watch', 'BT'),
    ('propose', 'BT', 'BUY', '--market', '--quantity', '140'),
], ids=lambda argv: ' '.join(argv[:2]))
def test_no_dispatched_command_takes_the_text_before_a_dot_for_the_stored_ticker(dotted_stack, capsys, argv):
    """`BT.A` is stored and IB lists no ticker `BT`: typed as `BT`, nothing is resolved, ordered,
    quoted, added to a universe or proposed as BT Group. The command says it could not resolve
    the text and shows no `BT.A`."""
    out = run_cli(dotted_stack.sdk, capsys, *argv)
    service = dotted_stack.service
    assert service.orders == [], f'`{" ".join(argv)}` sent an order for conId {service.sent_conids()}'
    assert service.snapshots == [], f'`{" ".join(argv)}` took a quote for {[c.symbol for c in service.snapshots]}'
    assert stored(dotted_stack.db, 'us_watch') == [], f'`{" ".join(argv)}` stored a row'
    assert ProposalStore(dotted_stack.db).query() == [], f'`{" ".join(argv)}` stored a proposal'
    assert 'Could not resolve' in out and 'BT.A' not in out and '46681391' not in out, out
    assert set(service.asked_of_ib()) == {('BT', 'STK', '', '')}


@pytest.mark.parametrize('argv', [
    ('resolve', 'BA', '--exchange', 'LSE'),
    ('buy', 'BA', '--market', '--quantity', '140', '--exchange', 'LSE'),
    ('sell', 'BA', '--limit', '41.37', '--quantity', '140', '--exchange', 'LSE'),
    ('snapshot', 'BA', '--source', 'ib', '--exchange', 'LSE'),
    ('universe', 'add', 'uk_watch', 'BA', '--exchange', 'LSE', '--currency', 'GBP'),
    ('propose', 'BA', 'BUY', '--market', '--quantity', '140', '--exchange', 'LSE'),
    ('buy', 'BA', '--market', '--quantity', '140', '--exchange', 'LSE', '--currency', 'GBP'),
    ('buy', 'BT', '--market', '--quantity', '140', '--exchange', 'LSE'),
    ('buy', 'RCI', '--market', '--quantity', '140', '--exchange', 'TSE'),
    ('universe', 'add', 'ca_watch', 'RCI', '--exchange', 'TSE', '--currency', 'CAD'),
], ids=lambda argv: ' '.join(argv))
def test_no_dispatched_command_takes_the_text_before_a_dot_on_the_dotted_tickers_exchange_for_that_ticker(
        dotted_stack, capsys, argv):
    """Through the real parser and dispatch, with `--exchange`. `BA.`, `BT.A` and `RCI.B` are stored; IB lists
    them, Boeing as `BA` and Rogers' New York listing as `RCI` - and nothing called `BA` or `BT` in London or
    `RCI` in Toronto. `BA --exchange LSE` is not resolved, ordered, quoted, added to a universe or proposed as
    BAE Systems, the one stored row LSE leaves; nor is `BT --exchange LSE` ordered as BT Group, or `RCI
    --exchange TSE` ordered or filed as the class B share. Each command says it could not resolve the text and
    shows no dotted ticker; IB is asked for the text as typed, on the exchange (and in the currency) typed.
    (`universe add uk_watch BA --exchange LSE --currency GBP` is the one that would do lasting harm: it files
    the first row `resolve` gives it, with no check of its own.)"""
    out = run_cli(dotted_stack.sdk, capsys, *argv)
    service, db = dotted_stack.service, dotted_stack.db
    typed = argv[3] if argv[0] == 'universe' else argv[1]
    exchange = argv[argv.index('--exchange') + 1]
    currency = argv[argv.index('--currency') + 1] if '--currency' in argv else ''
    command = f'`{" ".join(argv)}`'
    assert service.orders == [], f'{command} sent an order for conId {service.sent_conids()}'
    assert service.snapshots == [], f'{command} took a quote for {[(c.conId, c.symbol) for c in service.snapshots]}'
    for name in ('uk_watch', 'ca_watch'):
        assert stored(db, name) == [], f'{command} stored {stored_ids(db, name)} in {name}'
    assert ProposalStore(db).query() == [], f'{command} stored a proposal'
    assert 'Could not resolve' in out, out
    for spec in DOTTED:
        assert spec['symbol'] not in out and str(spec['con_id']) not in out, out
    assert set(service.asked_of_ib()) == {(typed, 'STK', exchange, currency)}, service.asked_of_ib()
    assert set(service.local_questions) == {(typed, exchange, '', 'STK')}, (
        f'{command}: the catalogue was asked {sorted(set(service.local_questions))} - not only for the text typed')
    assert stored(db, 'watch') == [definition(**spec) for spec in DOTTED] + [definition(**AMD)]


@pytest.mark.parametrize('argv', [
    ('resolve', 'RCI', '--exchange', 'SMART'),
    ('buy', 'RCI', '--market', '--quantity', '140', '--exchange', 'SMART'),
    ('sell', 'RCI', '--limit', '41.37', '--quantity', '140', '--exchange', 'SMART'),
    ('universe', 'add', 'us_watch', 'RCI', '--exchange', 'SMART', '--currency', 'USD'),
], ids=lambda argv: ' '.join(argv))
def test_a_dispatched_command_for_the_text_before_a_dot_on_the_dotted_tickers_route_is_for_the_listing_ib_has(
        dotted_stack, capsys, argv):
    """Through the real parser and dispatch, on the ROUTE of the stored `RCI.B` - SMART - where IB lists the New
    York `RCI`: each command does what it does to that listing, conId 11017 - shown, ordered, filed - and
    nothing to the class B share, the one stored row SMART leaves, which the answer never shows. IB is asked
    for `RCI` on SMART as typed."""
    out = run_cli(dotted_stack.sdk, capsys, *argv)
    service, db = dotted_stack.service, dotted_stack.db
    command = f'`{" ".join(argv)}` beside a stored RCI.B'
    assert 'RCI.B' not in out and str(ROGERS_B['con_id']) not in out, out
    assert service.sent_conids() == ([ROGERS_NYSE['con_id']] if argv[0] in ('buy', 'sell') else []), (
        f'{command} sent an order for conId {service.sent_conids()}')
    assert all(order['contract'].symbol == 'RCI' for order in service.orders)
    assert stored(db, 'us_watch') == ([definition(**ROGERS_NYSE)] if argv[0] == 'universe' else []), (
        f'{command} stored {stored_ids(db, "us_watch")}')
    if argv[0] == 'resolve':
        assert str(ROGERS_NYSE['con_id']) in out
    currency = 'USD' if argv[0] == 'universe' else ''
    assert set(service.asked_of_ib()) == {('RCI', 'STK', 'SMART', currency)}, service.asked_of_ib()
    assert set(service.local_questions) == {('RCI', 'SMART', '', 'STK')}, service.local_questions
    assert stored(db, 'watch') == [definition(**spec) for spec in DOTTED] + [definition(**AMD)]


@pytest.mark.parametrize('argv', [
    ('resolve', 'BA.', '--exchange', 'LSE'),
    ('buy', 'BA.', '--market', '--quantity', '140', '--exchange', 'LSE'),
    ('sell', 'BA.', '--limit', '41.37', '--quantity', '140', '--exchange', 'LSE'),
    ('universe', 'add', 'uk_watch', 'BA.', '--exchange', 'LSE', '--currency', 'GBP'),
    ('propose', 'BA.', 'BUY', '--market', '--quantity', '140', '--exchange', 'LSE'),
], ids=lambda argv: ' '.join(argv[:2]))
def test_a_dispatched_command_for_a_ticker_with_a_dot_on_its_exchange_is_for_that_ticker(dotted_stack, capsys, argv):
    """And the dotted ticker itself, typed whole with its exchange, is itself for every command:
    `BA. --exchange LSE` is BAE Systems - conId 29609134 - shown, ordered, filed and proposed
    from the stored row, with the dot the operator typed; it is never Boeing, which IB lists as
    `BA`, and IB is not asked."""
    out = run_cli(dotted_stack.sdk, capsys, *argv)
    service, db = dotted_stack.service, dotted_stack.db
    proposals = ProposalStore(db).query()
    command = f'`{" ".join(argv)}`'
    assert '4762' not in out, out
    assert service.sent_conids() == ([29609134] if argv[0] in ('buy', 'sell') else []), (
        f'{command} sent an order for conId {service.sent_conids()}')
    assert all(order['contract'].symbol == 'BA.' for order in service.orders)
    assert stored(db, 'uk_watch') == ([definition(**BAE_SYSTEMS)] if argv[0] == 'universe' else []), (
        f'{command} stored {stored_ids(db, "uk_watch")}')
    assert [(p.symbol, p.metadata.get('con_id')) for p in proposals] == (
        [('BA.', 29609134)] if argv[0] == 'propose' else []), (
        f'{command} proposed {[(p.symbol, p.metadata.get("con_id")) for p in proposals]}')
    if argv[0] == 'resolve':
        assert '29609134' in out and 'BA.' in out
    assert service.ib_requests == [], f'{command} asked IB {service.asked_of_ib()}'


TOKYO_SAID = 'if Tokyo is meant: 4391 --exchange TSEJ (TSE is Toronto)'


def test_an_exchange_near_a_stored_venue_is_not_that_venue_for_the_service_or_the_sdk(near_stack):
    """`TSE` is Toronto; Tokyo is `TSEJ`. The Tokyo ticker 4391 on TSE and Royal Bank of Canada
    on TSEJ - a hint that is a prefix of the stored venue, and one the stored venue is a prefix
    of: trader_service answers neither with a row, the SDK resolves neither, IB is asked for
    the ticker on exactly the exchange typed, and no order goes out. On the venue each IS
    listed on, each is found."""
    service, sdk = near_stack.service, near_stack.sdk
    for text, exchange in (('4391', 'TSE'), ('RY', 'TSEJ')):
        assert service.resolve_symbol(text, exchange=exchange) == []
        assert service.resolve_symbol(text, exchange=exchange, sec_type='STK') == []
        assert sdk.resolve(text, exchange=exchange) == [], f'{text} on {exchange} resolved to a listing elsewhere'
        with pytest.raises(ValueError) as refused:                  # the words name the other venue (2026-12-24), nothing asks it
            sdk.buy(text, quantity=300, market=True, exchange=exchange)
        assert str(refused.value) == f'Could not resolve symbol: {text}' + (f' ({TOKYO_SAID})' if text == '4391' else '')
    assert service.orders == []
    assert set(service.asked_of_ib()) == {('4391', 'STK', 'TSE', ''), ('RY', 'STK', 'TSEJ', '')}
    assert sdk.resolve('4391', exchange='TSEJ') == [definition(**TOKYO_4391)]
    assert sdk.resolve('RY', exchange='TSE') == [definition(**RY_TORONTO)]


@pytest.mark.parametrize('argv', [
    ('resolve', '4391', '--exchange', 'TSE'),
    ('universe', 'add', 'ca_watch', '4391', '--exchange', 'TSE', '--currency', 'CAD'),
    ('buy', '4391', '--market', '--quantity', '300', '--exchange', 'TSE'),
    ('propose', '4391', 'BUY', '--market', '--quantity', '300', '--exchange', 'TSE'),
    ('resolve', 'RY', '--exchange', 'TSEJ'),
    ('universe', 'add', 'jp_watch', 'RY', '--exchange', 'TSEJ', '--currency', 'JPY'),
], ids=lambda argv: ' '.join(argv))
def test_no_dispatched_command_takes_an_exchange_near_a_stored_venue_for_that_venue(near_stack, capsys, argv):
    """The same through the real parser and dispatch. `mmr universe add ca_watch 4391 --exchange
    TSE` is the one that would do lasting harm: `universe add` stores the first row `resolve`
    gives it, with no check of its own, so a catalogue that read TSE as TSEJ would file the
    Tokyo listing in a Canadian watchlist as the answer to a Toronto question. Nothing is
    shown, stored, proposed or ordered for the listing on the other exchange."""
    out = run_cli(near_stack.sdk, capsys, *argv)
    for name in ('ca_watch', 'jp_watch'):
        assert stored(near_stack.db, name) == [], (
            f'`{" ".join(argv)}` stored {stored_ids(near_stack.db, name)} in {name}')
    assert near_stack.service.orders == [], f'an order went out for {near_stack.service.sent_conids()}'
    assert ProposalStore(near_stack.db).query() == []
    assert '128221987' not in out and '4458964' not in out, out      # neither listing is shown for the other venue
    if argv[0] in ('resolve', 'universe'):                           # the two whose answer IS the catalogue's
        how = '' if 'RY' in argv else f' {TOKYO_SAID}' if argv[0] == 'resolve' else f'. {TOKYO_SAID}'
        assert out == f'Could not resolve: {"4391" if "4391" in argv else "RY"}{how}'


@pytest.fixture
def valid_only_stack(db, monkeypatch):
    """Apple in `watch` as the catalogue stores a US stock: routed through SMART, listed on
    NASDAQ, and valid on ARCA and BATS as well. IB answers a question with exactly what it
    states (``listed_exactly``) and lists the share on SMART and NASDAQ and nowhere else, so
    whatever answers for ARCA or BATS is production's own doing."""
    config = catalogue_config(monkeypatch, db)
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**AAPL_EVERYWHERE), definition(**AMD)]))
    service = Service(accessor, ib=listed_exactly(AAPL_EVERYWHERE, AMD))
    sdk = sdk_for(service)
    sdk._container = SimpleNamespace(config=lambda: config)        # where `propose` would store a proposal
    return SimpleNamespace(db=db, accessor=accessor, service=service, sdk=sdk)


def test_a_venue_a_stored_listing_is_only_valid_on_is_not_its_venue_for_the_service_or_the_sdk(valid_only_stack):
    """Typed with ARCA or BATS as the exchange - venues the stored Apple row is VALID on and
    neither routed nor listed on - trader_service answers with no row, by ticker and by conId;
    the SDK resolves nothing; IB is asked for AAPL on exactly the exchange typed; the order by
    ticker is refused, and so is the order by conId, whose stored row IB confirms and which is
    still not a listing ON that exchange. Nothing reaches the order RPC. Typed on NASDAQ or on
    SMART it is the stored row - before and after - and the order goes out for it without IB."""
    service, sdk = valid_only_stack.service, valid_only_stack.sdk
    apple = definition(**AAPL_EVERYWHERE)
    for venue in ('NASDAQ', 'SMART'):
        assert service.resolve_symbol('AAPL', exchange=venue, sec_type='STK') == [apple]
        assert sdk.resolve('AAPL', exchange=venue) == [apple] and sdk.resolve(265598, exchange=venue) == [apple]
    assert service.ib_requests == []
    for venue in ('ARCA', 'BATS'):
        for question in ('AAPL', 265598):
            for hints in ({'exchange': venue}, {'exchange': venue, 'sec_type': 'STK'}):
                answer = service.resolve_symbol(question, **hints)
                assert answer == [], (
                    f'trader_service answered {question!r} {hints} with a row that is only valid there: '
                    f'{[(row.conId, row.exchange, row.primaryExchange) for row in answer]}')
            resolved = sdk.resolve(question, exchange=venue)
            assert resolved == [], (
                f'{question!r} on {venue} resolved to {[(row.conId, row.exchange) for row in resolved]}')
        with pytest.raises(ValueError, match='Could not resolve symbol: AAPL$'):
            sdk.buy('AAPL', quantity=140, market=True, exchange=venue)
        with pytest.raises(ValueError, match=f"No exact contract for 265598 .*exchange='{venue}'"):
            sdk.sell(265598, quantity=25, market=True, exchange=venue)
    assert service.orders == [], f'an order went out for {service.sent_conids()}'
    assert {asked for asked in service.asked_of_ib() if asked[0]} == {
        ('AAPL', 'STK', 'ARCA', ''), ('AAPL', 'STK', 'BATS', '')}
    asked_of_ib = len(service.ib_requests)
    sdk.buy('AAPL', quantity=140, market=True, exchange='NASDAQ')
    sdk.sell(265598, quantity=25, market=True, exchange='SMART')
    assert service.sent_conids() == [265598, 265598] and len(service.ib_requests) == asked_of_ib


@pytest.mark.parametrize('argv', [
    ('resolve', 'AAPL', '--exchange', 'ARCA'),
    ('universe', 'add', 'us_watch', 'AAPL', '--exchange', 'ARCA', '--currency', 'USD'),
    ('buy', 'AAPL', '--market', '--quantity', '140', '--exchange', 'BATS'),
    ('propose', 'AAPL', 'BUY', '--market', '--quantity', '140', '--exchange', 'BATS'),
], ids=lambda argv: ' '.join(argv))
def test_no_dispatched_command_takes_a_venue_a_listing_is_only_valid_on_for_its_venue(valid_only_stack, capsys, argv):
    """The same through the real parser and dispatch: with `--exchange ARCA` or `--exchange BATS`
    nothing is shown, filed in a universe, ordered or proposed for the stored SMART row."""
    out = run_cli(valid_only_stack.sdk, capsys, *argv)
    assert stored(valid_only_stack.db, 'us_watch') == [], (
        f'`{" ".join(argv)}` stored {stored_ids(valid_only_stack.db, "us_watch")}')
    assert valid_only_stack.service.orders == [], f'an order went out for {valid_only_stack.service.sent_conids()}'
    assert ProposalStore(valid_only_stack.db).query() == []
    assert '265598' not in out, out
    if argv[0] in ('resolve', 'universe'):                           # the two whose answer IS the catalogue's
        assert out == 'Could not resolve: AAPL'


# ---------------------------------------------------------------------------
# The accessor: universes
# ---------------------------------------------------------------------------

def test_a_universe_that_was_never_written_reads_as_empty_and_is_not_created(db):
    accessor = accessor_for(db)
    first = accessor.get('never_written')
    assert (first.name, first.security_definitions) == ('never_written', [])
    first.security_definitions.append(definition(**AMD))           # a caller's list, not a shared one
    assert accessor.get('another').security_definitions == []
    assert accessor.list_universes() == [] and accessor.get_all() == []


def test_a_stored_object_that_is_not_a_universe_is_not_read_as_one(db):
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**AMD)]))
    accessor.library.write('settings', {'not': 'a universe'})
    assert accessor.get('settings') is None
    assert [universe.name for universe in accessor.get_all()] == ['watch']
    assert accessor.list_universes_count() == {'watch': 1}
    assert accessor.resolve_symbol('AMD') == [definition(**AMD)]


def test_counts_and_contents_follow_the_store(db):
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BHP_ASX), definition(**BHP_ADR)]))
    accessor.update(Universe('portfolio', [definition(**AMD)]))
    accessor.update(Universe('empty', []))
    accessor.update(Universe('_internal', [definition(**STM_PARIS)]))
    assert accessor.list_universes_count() == {'portfolio': 1, 'empty': 0, 'watch': 2}
    assert [(u.name, len(u.security_definitions)) for u in accessor.get_all()] == [
        ('portfolio', 1), ('empty', 0), ('watch', 2)]
    assert accessor.get('watch').name == 'watch'
    assert accessor.get('_internal').security_definitions == [definition(**STM_PARIS)]   # hidden, not gone


def test_find_contract_names_the_first_universe_that_holds_the_conid(db):
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BHP_ASX), definition(**AMD)]))
    accessor.update(Universe('portfolio', [definition(**AMD)]))
    assert accessor.find_contract(Contract(conId=4391)).name == 'portfolio'
    assert accessor.find_contract(Contract(conId=4036812)).name == 'watch'
    assert accessor.find_contract(Contract(conId=4721)) is None
    # by conId only: another instrument with the same ticker is not "found"
    assert accessor.find_contract(Contract(conId=999, symbol='AMD')) is None


def test_a_universe_finds_a_row_by_conid_or_by_ticker_and_never_confuses_the_two():
    universe = Universe('jp', [definition(**AMD), definition(**TOKYO_4391), definition(**BHP_ASX)])
    assert universe.find_symbol(4391) == definition(**AMD)
    assert universe.find_symbol('4391') == definition(**TOKYO_4391)
    assert universe.find_symbol('BHP') == definition(**BHP_ASX)
    assert universe.find_symbol('BHP.ASX') is None and universe.find_symbol(4392) is None
    assert universe.find_symbol('128221987') is None
    assert universe.find_contract(Contract(conId=4036812)) == definition(**BHP_ASX)
    assert universe.find_contract(Contract(conId=4391, symbol='4391')) == definition(**AMD)
    assert universe.find_contract(Contract(conId=1, symbol='BHP')) is None
    assert (universe.name, len(universe.security_definitions)) == ('jp', 3)


def test_a_universe_finds_a_ticker_only_by_the_whole_ticker_and_a_conid_only_by_the_whole_number():
    """`universe remove` looks its symbol up here. BHP is held beside BH, and BHP is stored
    first, so a lookup by prefix would hand out BHP for `BH`: `BH` finds the BH row, `BHP` the
    BHP row, and where BH is not held `BH` finds nothing beside a `BHP` that is found. A text
    that is part of a held ticker or holds one finds nothing; nor does a number that is part
    of a held conId or holds one, by ``find_symbol`` or by ``find_contract``."""
    sydney, biglari, amd, tokyo = (definition(**row) for row in (BHP_ASX, BH, AMD, TOKYO_4391))
    universe = Universe('watch', [sydney, biglari, amd, tokyo])
    assert universe.find_symbol('BHP') == sydney and universe.find_symbol('BH') == biglari
    without_bh = Universe('watch', [sydney, amd, tokyo])
    assert without_bh.find_symbol('BH') is None and without_bh.find_symbol('BHP') == sydney
    for text in ('B', 'HP', 'H', 'BHPX', 'XBH', 'AM', 'MD', 'AMDX', '439', '391', '43910'):
        assert universe.find_symbol(text) is None, f'{text!r} found {universe.find_symbol(text)}'
    for number in (439, 43910, 403681, 40368127, 12822198):
        assert universe.find_symbol(number) is None, number
        assert universe.find_contract(Contract(conId=number)) is None, number
    assert universe.find_symbol(4391) == amd and universe.find_contract(Contract(conId=4036812)) == sydney


def test_a_universe_does_not_find_a_ticker_by_its_first_word_or_by_most_of_its_characters():
    """BRK B, GOOGL and the preferred share JPM PRC are held; `BRK`, `GOOG` and `JPM` are not.
    The first word of a held ticker finds nothing - not where one class share is held and not
    where both are - nor do four of GOOGL's five characters, five and six of JPM PRC's seven,
    a last word or the last four characters; nor do seven or eight of the nine digits of a
    held conId, by ``find_symbol`` or by ``find_contract``. With GOOG and JPM held as well -
    after the tickers that start with them, or before - each text finds its OWN row; and where
    only GOOG and JPM are held, `GOOGL` and `JPM PRC` find nothing."""
    class_a, class_b, googl, goog, common, preferred, tokyo = (
        definition(**row) for row in (BRK_A, BRK_B, GOOGL, GOOG, JPM, JPM_PRC, TOKYO_4391))
    universe = Universe('watch', [class_b, googl, preferred, tokyo])
    assert universe.find_symbol('BRK B') == class_b and universe.find_symbol('GOOGL') == googl
    assert universe.find_symbol('JPM PRC') == preferred
    for text in ('BRK', 'B', 'GOOG', 'OOGL', 'JPM', 'JPM P', 'JPM PR', 'PRC'):
        assert universe.find_symbol(text) is None, f'{text!r} found {universe.find_symbol(text)}'
    for number in (1282219, 12822198, 2822198, 28221987):
        assert universe.find_symbol(number) is None, number
        assert universe.find_contract(Contract(conId=number)) is None, number
    both_classes = Universe('watch', [class_a, class_b])
    assert both_classes.find_symbol('BRK') is None
    assert both_classes.find_symbol('BRK A') == class_a and both_classes.find_symbol('BRK B') == class_b
    for rows in ([googl, goog, preferred, common], [goog, googl, common, preferred]):
        held = Universe('watch', rows)
        assert held.find_symbol('GOOG') == goog and held.find_symbol('GOOGL') == googl
        assert held.find_symbol('JPM') == common and held.find_symbol('JPM PRC') == preferred
    only_the_short = Universe('watch', [goog, common])
    assert only_the_short.find_symbol('GOOGL') is None and only_the_short.find_symbol('JPM PRC') is None


def test_a_universe_does_not_find_a_ticker_by_the_text_before_or_after_its_dot():
    """`universe remove` looks its symbol up here, and here a text is compared whole, the dot and
    all: ``find_symbol`` has no `TICKER.EXCHANGE` reading. `BA.` (BAE Systems), `BT.A` and `RCI.B`
    are held; Boeing's `BA` and Rogers' New York `RCI` are not. Each dotted ticker finds its own
    row, and EVERY proper part of each finds nothing: the text before the dot, the text after
    it, the text with the dot and nothing after it (`BT.`), the dot itself.
      - With `BA` and `RCI` held as well - before the dotted tickers, or after them - each text
        finds its OWN row.
      - Where only `BA` and `RCI` are held, `BA.`, `RCI.B` and `RCI.` find nothing, and neither
        does `BA.LSE`: a held ticker is not the text without ITS dot, or before it, either."""
    bae, bt, rogers_b, boeing, rogers, amd = (
        definition(**row) for row in (BAE_SYSTEMS, BT_GROUP, ROGERS_B, BOEING, ROGERS_NYSE, AMD))
    universe = Universe('watch', [amd, bae, bt, rogers_b])
    asked = []
    for row in (bae, bt, rogers_b):
        assert universe.find_symbol(row.symbol) == row
        for part in near_parts(row.symbol):
            found = universe.find_symbol(part)
            assert found is None, (
                f'{part!r}, a part of the held {row.symbol!r}, found {(found.conId, found.symbol)}')
            asked.append(part)
    assert {'BA', 'BT', 'RCI', 'A', 'B', 'BT.', 'RCI.', '.A', '.B', '.'} <= set(asked) and len(asked) == 28
    for rows in ([boeing, bae, rogers, rogers_b], [bae, boeing, rogers_b, rogers]):
        held = Universe('watch', rows)
        for text, own in (('BA', boeing), ('BA.', bae), ('RCI', rogers), ('RCI.B', rogers_b)):
            found = held.find_symbol(text)
            assert found == own, (f'{text!r}, with {[row.symbol for row in rows]} held, found '
                                  f'{found and (found.conId, found.symbol)}')
    only_the_plain = Universe('watch', [boeing, rogers, amd])
    for text in ('BA.', 'RCI.B', 'RCI.', 'BA.L', 'BA.LSE'):
        found = only_the_plain.find_symbol(text)
        assert found is None, f'{text!r} found {(found.conId, found.symbol)}'


def test_a_universe_does_not_find_a_longer_ticker_by_the_text_before_a_dot():
    """The same in a universe for dotted tickers that are longer than those three on one count each:
    `MAERSK.B` - six characters before its dot - `ALIV.SDB` - three after it - and `BCE.PR.A`, which has two
    dots, are held; `BCE`, the New York listing, is not. Each finds its own row, and EVERY proper part of each
    finds nothing: `MAERSK`, `ALIV` and `BCE`; the text before the LAST dot, `BCE.PR`; the piece between the
    dots; the text after a dot; the text with a dot at its end.
      - With `BCE` held as well - before the preferred share, or after it - each text finds its OWN row, and
        `BCE.PR`, `BCE.` and `PR.A` still find nothing.
      - Where only `BCE` is held, `BCE.PR.A`, `BCE.PR`, `BCE.`, `BCE.PR.` and `BCE.TSE` find nothing: a held
        ticker is not the text before a dot of the text asked for either.
    (Constructed tickers of every size up to sixteen characters are asked the same way in
    ``test_no_part_of_a_dotted_ticker_of_any_size_names_its_row``.)"""
    maersk, autoliv, preferred, common, amd = (
        definition(**row) for row in (MAERSK_B, ALIV_SDB, BCE_PR_A, BCE, AMD))
    universe = Universe('watch', [amd, maersk, autoliv, preferred])
    asked = []
    for row in (maersk, autoliv, preferred):
        assert universe.find_symbol(row.symbol) == row
        for part in near_parts(row.symbol):
            found = universe.find_symbol(part)
            assert found is None, (
                f'{part!r}, a part of the held {row.symbol!r}, found {(found.conId, found.symbol)}')
            asked.append(part)
    assert {'MAERSK', 'ALIV', 'BCE', 'BCE.PR', 'PR', 'PR.A', 'B', 'SDB', 'A', 'MAERSK.', 'BCE.PR.'} <= set(asked)
    assert len(asked) == 35 + 35 + 34
    for rows in ([common, preferred, amd], [preferred, common, amd]):
        held = Universe('watch', rows)
        for text, own in (('BCE', common), ('BCE.PR.A', preferred), ('BCE.PR', None), ('BCE.', None), ('PR.A', None)):
            found = held.find_symbol(text)
            assert found == own, (f'{text!r}, with {[row.symbol for row in rows]} held, found '
                                  f'{found and (found.conId, found.symbol)}')
    only_the_common = Universe('watch', [common, amd])
    for text in ('BCE.PR.A', 'BCE.PR', 'BCE.', 'BCE.PR.', 'BCE.TSE'):
        found = only_the_common.find_symbol(text)
        assert found is None, f'{text!r} found {(found.conId, found.symbol)}'


def test_a_universe_does_not_find_a_ticker_by_seven_of_its_eight_characters():
    """One character past the pool, whose longest ticker has seven. The preferred share `SCHW
    PRD` - eight characters - is held; the common stock `SCHW` and the other series `SCHW PRJ`
    are not. Seven of its eight characters (`SCHW PR`) find nothing; nor do its last seven, six
    from inside it, its first word, its last word, the other series or the eight and one more.
    With all three held, in either order, each text finds its OWN row; and where only the
    common stock is held, `SCHW PRD` and `SCHW PR` find nothing. (EVERY proper part of tickers
    of up to sixteen characters is asked in the LONG TICKERS section.)"""
    common, series_d, series_j, amd = (definition(**row) for row in (SCHW, SCHW_PRD, SCHW_PRJ, AMD))
    universe = Universe('watch', [amd, series_d])
    assert universe.find_symbol('SCHW PRD') == series_d
    for text in ('SCHW PR', 'CHW PRD', 'CHW PR', 'SCHW', 'PRD', 'SCHW PRJ', 'SCHW PRDX'):
        found = universe.find_symbol(text)
        assert found is None, f'{text!r} found {(found.conId, found.symbol)}'
    for rows in ([common, series_d, series_j], [series_j, series_d, common]):
        held = Universe('watch', rows)
        for row in (common, series_d, series_j):
            assert held.find_symbol(row.symbol) == row, row.symbol
        assert held.find_symbol('SCHW PR') is None and held.find_symbol('SCHW P') is None
    only_the_common = Universe('watch', [common, amd])
    assert only_the_common.find_symbol('SCHW PRD') is None and only_the_common.find_symbol('SCHW PR') is None


CONID_4391_SPELLED = ('4391', '04391', '+4391', '4_391', ' 4391', '4391 ', '4391.0', '４３９１')


def test_a_text_that_only_spells_a_conid_is_not_that_conid(db):
    """A text is a ticker, however it spells a number. AMD (conId 4391) and the Sydney listing
    of BHP are held and no ticker is a number. The text `4391` finds nothing, and neither does
    any other text that could be READ as that number: with a leading zero, a sign, an
    underscore, space around it, a decimal point, or in full-width digits. In a universe and in
    the catalogue; the int 4391 finds AMD."""
    amd, sydney = definition(**AMD), definition(**BHP_ASX)
    universe = Universe('us', [amd, sydney])
    accessor = accessor_for(db)
    accessor.update(universe)
    assert universe.find_symbol(4391) == amd and accessor.resolve_symbol(4391) == [amd]
    for text in CONID_4391_SPELLED:
        assert universe.find_symbol(text) is None, f'the text {text!r} found the row whose conId is 4391'
        assert accessor.resolve_symbol(text) == [], f'the text {text!r} was answered with the row whose conId is 4391'
        assert accessor.resolve_symbol(text, universe='us') == [], text
    assert universe.find_symbol(4391) == amd and accessor.resolve_symbol(4391) == [amd]


def test_today_a_universe_compares_a_ticker_as_written():
    """TODAY, pinned by name (the same reservation as for the catalogue's own comparison above:
    these spellings name no other instrument): another case or a space around the ticker finds
    nothing in a universe either, so `universe remove watch bhp` removes nothing."""
    universe = Universe('watch', [definition(**BHP_ASX), definition(**BRK_B)])
    assert universe.find_symbol('BHP') == definition(**BHP_ASX)
    for text in ('bhp', 'Bhp', ' BHP', 'BHP ', 'BRKB', 'BRK.B', 'BRK  B'):
        assert universe.find_symbol(text) is None, text


def test_today_a_universe_compares_a_ticker_with_a_dot_as_written():
    """TODAY, pinned by name beside the catalogue's pin of the same spellings: a class share IB
    writes with a dot is found in a universe as IB writes it; with a hyphen, a space or a slash
    where the dot is, with nothing there, or in another case, nothing is found. (The ticker with
    a FINAL dot left off is not in this pin: `BA` for `BA.` is another company - the rule above.)"""
    universe = Universe('watch', [definition(**ROGERS_B), definition(**BT_GROUP), definition(**AMD)])
    assert universe.find_symbol('RCI.B') == definition(**ROGERS_B)
    assert universe.find_symbol('BT.A') == definition(**BT_GROUP)
    for text in ('RCI-B', 'RCI B', 'RCI/B', 'RCIB', 'rci.b', 'BT-A', 'BT A', 'BTA', 'bt.a'):
        assert universe.find_symbol(text) is None, text


def test_a_text_that_is_another_field_of_a_row_is_not_its_ticker(db):
    """A text names a row by its ticker and by nothing else the row carries. AMD - routed
    through SMART, listed on NASDAQ, in USD, a stock, named `ADVANCED MICRO DEVICES` - and the
    Sydney listing of BHP are held in `watch`. Its route, its listing venue, its currency, its
    security type, its long name or a word of it, and the name of its universe find nothing:
    in the universe, and in the catalogue. `AMD` finds AMD."""
    amd, sydney = definition(**dict(AMD, long_name='ADVANCED MICRO DEVICES')), definition(**BHP_ASX)
    universe = Universe('watch', [amd, sydney])
    accessor = accessor_for(db)
    accessor.update(universe)
    assert (amd.exchange, amd.primaryExchange, amd.currency, amd.secType, amd.longName) == (
        'SMART', 'NASDAQ', 'USD', 'STK', 'ADVANCED MICRO DEVICES')
    for text in ('SMART', 'NASDAQ', 'USD', 'STK', 'ASX', 'AUD', 'ADVANCED MICRO DEVICES', 'ADVANCED', 'watch'):
        assert universe.find_symbol(text) is None, f'{text!r} found {universe.find_symbol(text)}'
        assert accessor.resolve_symbol(text) == [], f'{text!r} was answered with a row that only carries it'
    assert universe.find_symbol('AMD') == amd and accessor.resolve_symbol('AMD') == [amd]


def test_today_a_universe_compares_a_digit_ticker_as_written():
    """TODAY, pinned by name beside the catalogue's own pin of the same spellings: Hong Kong's
    `0700` is found as `0700`; without its zero, or with one more, nothing is found - a ticker
    of digits is compared as text and not as the number it spells."""
    universe = Universe('hk', [definition(**TENCENT), definition(**AMD)])
    assert universe.find_symbol('0700') == definition(**TENCENT)
    for text in ('700', '00700'):
        assert universe.find_symbol(text) is None, text


# ---------------------------------------------------------------------------
# NEAR MISSES for all catalogues: tickers, venues, types and conIds that are
# parts of one another, and questions that are a part of what is stored or one
# keystroke away from it
# ---------------------------------------------------------------------------
#
# The rule, literally - it is not imported from the implementation. An int is a
# conId and a text is a ticker, and either names a row only when it is the WHOLE
# of that row's conId or ticker. An exchange names the row's route or its
# listing venue, whole, and nothing else about the row (not a venue it is merely
# valid on). A security type is the row's, whole. A universe hint names ONE
# universe by its whole name: only its rows answer, and a name that is no
# universe's has none. A hint that is not stated is no condition. (A text with a
# dot is `TICKER.EXCHANGE` and is pinned above; none is drawn here. Case and
# surrounding space are today's pins above; the texts drawn here are upper case
# and unpadded.)
#
# "Near" is what a lookup that is merely close would confuse: a proper part (a
# prefix, a suffix, an inner piece) and one keystroke (a character more, one
# changed, two swapped, one dropped) - a matcher by prefix, by containment or by
# edit distance answers one of them with the stored row.
#
# WHICH near miss a drawn question is, is a draw. So besides one drawn question
# of each shape, every example of every property here asks EVERY proper part of
# every ticker (and, where an int can be asked, of every conId) it stores, with
# no hints: what a property catches then depends only on what its catalogue
# holds, not on which of a ticker's parts was drawn. What a catalogue holds is
# still a draw, and an uneven one: the catalogues of one run resemble each
# other, and a run can go by without one that stores a ticker of two words or
# of five characters. So two kinds of part are reported as events (the first
# word of a stored ticker; four or more characters that one starts with), and
# their being asked in EVERY run is left to the examples above and to the
# sweeps over the whole pool below, which draw nothing.

def names_the_row(row, question) -> bool:
    return row.conId == question if type(question) is int else row.symbol == question


def asked_for(row, question, exchange='', sec_type='') -> bool:
    return (names_the_row(row, question)
            and exchange in ('', row.exchange, row.primaryExchange)
            and sec_type in ('', row.secType))


def merely_valid_on(row) -> list:
    """The venues IB says a row is valid on that are neither its route nor its listing venue: what
    the rule above means by "merely valid on"."""
    return [venue for venue in dict.fromkeys(str(row.validExchanges).split(','))
            if venue and venue not in (row.exchange, row.primaryExchange)]


ONLY_VALID = 'its whole name on a venue it is only valid on'
THROUGH_SMART = 'a row routed through SMART, asked for on a venue it is only valid on'


@st.composite
def near_catalogues(draw, sec_types=('STK', 'STK') + NEAR_TYPES):
    """Instruments from the near pools, and one to three universes each holding up to four of
    them (the first at least one): an instrument can be stored in several universes, twice in
    one, or in none (then only IB knows it)."""
    specs = draw(near_instruments(sec_types=sec_types))
    names = draw(st.lists(st.sampled_from(('portfolio', 'watch', 'downloads')), min_size=1, max_size=3,
                          unique=True))
    return specs, {name: draw(st.lists(st.sampled_from(specs), min_size=0 if index else 1, max_size=4))
                   for index, name in enumerate(names)}


RIGHT, ANYTHING = 'right', 'anything'
NAME_PART, NAME_CHANGED = 'a part of its name', 'its name one keystroke away'
EXCHANGE_PART = 'a part of its exchange'
EXCHANGE_CHANGED = 'its exchange one keystroke away, or one it is only valid on'
TYPE_PART, TYPE_CHANGED = 'a part of its security type', 'its security type one keystroke away'
UNIVERSE_NEAR = 'the name of a universe that holds it, in part or one keystroke away'
NEAR_SHAPES = (NAME_PART, NAME_CHANGED, EXCHANGE_PART, EXCHANGE_CHANGED, TYPE_PART, TYPE_CHANGED, UNIVERSE_NEAR)
SHAPES = (RIGHT,) + NEAR_SHAPES + (ANYTHING,)


def some(*choices):
    """One of the non-empty lists with equal weight, then one of its members."""
    return st.one_of(*[st.sampled_from(list(values)) for values in choices if values])


@st.composite
def near_questions(draw, specs, universes, shape, tickers_only=False):
    """A question ABOUT one stored instrument, of the shape asked for:

      right             its whole ticker (or conId), with hints that are its own or absent
      a part of ...     a proper prefix, suffix or inner piece of its name (ticker or conId), of
                        its route or listing venue, or of its security type; the rest right
      ... one keystroke away
                        that value with one character more, one changed, two swapped or one
                        dropped from inside - for the exchange also a venue the instrument is
                        only VALID on, for the name also the number a digit ticker spells, as an
                        int; the rest right
      the name of a universe ...
                        a universe hint that is part of the name of a universe holding the
                        instrument, or that name one keystroke away, and no universe's name;
                        the rest right
      anything          every field drawn freely: right, near or from the pools

    so that a near miss in one filter is never hidden by a miss in another. Otherwise the
    universe hint is absent or names a universe that holds the instrument (any universe in the
    last shape). With ``tickers_only`` the name is always a text. The properties below ask one
    question of EVERY shape in every example: how often a near miss is asked does not depend on
    the draw."""
    about = draw(st.sampled_from([spec for held in universes.values() for spec in held]))
    symbol, con_id, own_type = about['symbol'], about['con_id'], about['sec_type']
    own_venues = [venue for venue in (about['exchange'], about['primary']) if venue]
    whole_names = [symbol]
    name_parts = [near_parts(symbol) or near_changes(symbol)]      # a one-letter ticker has no proper part
    name_changes = [near_changes(symbol)]
    pools = [NEAR_TICKERS]
    if not tickers_only:
        whole_names.append(con_id)
        name_parts.append(as_numbers(near_parts(str(con_id))))
        name_changes.append(as_numbers(near_changes(str(con_id))))
        name_changes.append([int(symbol)] if symbol.isdigit() else [])
        pools.append(NEAR_CONIDS)
    venue_parts = sorted({part for own in own_venues for part in near_parts(own)} - set(own_venues))
    venue_changes = sorted({change for own in own_venues for change in near_changes(own)} - set(own_venues))
    only_valid_on = sorted(set(about['valid'].split(',')) - set(own_venues))
    right_exchange, right_type = ['', ''] + own_venues, ['', '', own_type]
    if shape == ANYTHING:
        return (draw(some(whole_names, *name_parts, *name_changes, *pools)),
                draw(some(right_exchange, venue_parts, venue_changes, only_valid_on, NEAR_VENUES)),
                draw(st.sampled_from([''] + sorted(universes))),
                draw(some(right_type, near_parts(own_type), near_changes(own_type), NEAR_TYPES)))
    question = draw(some(*name_parts) if shape == NAME_PART else some(*name_changes) if shape == NAME_CHANGED
                    else some(whole_names))
    exchange = draw(some(venue_parts) if shape == EXCHANGE_PART
                    else some(venue_changes, only_valid_on) if shape == EXCHANGE_CHANGED else some(right_exchange))
    sec_type = draw(some(near_parts(own_type)) if shape == TYPE_PART else some(near_changes(own_type))
                    if shape == TYPE_CHANGED else some(right_type))
    holders = sorted(name for name, held in universes.items() if about in held)
    near_holders = sorted({near for name in holders for near in near_parts(name) + near_changes(name)}
                          - set(universes))
    universe = draw(some(near_holders) if shape == UNIVERSE_NEAR else some(['', '', ''] + holders))
    return question, exchange, universe, sec_type


def test_for_all_near_questions_the_catalogue_answers_with_exactly_the_rows_asked_for(db):
    """For ALL such catalogues and, on each, one question of EVERY shape - each asked twice
    (from the store, then from what the accessor remembers), all on one accessor: the answer is
    exactly the stored rows the rule above names - each once - and nothing else. A part of a
    ticker, a venue, a type or a conId, or one of them a keystroke away, names nothing. Every
    stored ticker and conId is asked whole at the end, so an answer remembered for a near
    question has not become the answer to it.

    And EVERY proper part of every stored ticker and conId is asked, with no hints - after the
    whole names have been answered and remembered, so that no remembered answer becomes a
    part's, and before they are asked whole once more. Which parts are asked is not a draw.

    And every stored row is asked for by its whole ticker and its whole conId on EVERY venue it
    is only VALID on (``ONLY_VALID``): which of them is asked is not a draw either, and the
    answer is the rule's - no row, unless another stored row of that name is routed or listed
    there. (How many of those rows were routed through SMART - the shape a US stock is stored
    in - is reported as an event and not asserted: it is what the catalogues drew, and under
    two Hypothesis seeds of sixty it was none. The property after this one stores EVERY
    generated instrument that way, and the sweep over the venues of the pool, below, asks it
    in every run with nothing drawn.)

    The store is in memory here (``MemoryStore``: some thousand questions on a DuckDB file take
    minutes); the accessor is production's. The test counts what it asked and fails unless,
    for each near shape, most questions were ones the catalogue had to answer with no row.
    (How often a part was the first word of a stored ticker of two words, or four or more
    characters that one starts with, is reported as a Hypothesis event and NOT asserted: it
    depends on what the drawn catalogues store. Measured over 240 seeds, a run asked for a
    first word between 2 and 77 times and for such a prefix between 0 and 101 times - in one
    run of the 240, never. That every such part of the pool is asked in every run is the
    statement of the sweep below, which draws nothing.)"""
    accessor = accessor_for(db)
    examples, asked = 150, collections.Counter()

    @settings(max_examples=examples, deadline=None)
    @given(data=st.data())
    def check(data):
        specs, universes = data.draw(near_catalogues())
        held = {name: [definition(**spec) for spec in rows] for name, rows in universes.items()}
        accessor.library = MemoryStore(held)
        accessor.invalidate_resolver_cache()
        everything = [row for name in sorted(held) for row in held[name]]
        tickers = {row.symbol for row in everything}
        questions = [(shape, *data.draw(near_questions(specs, universes, shape))) for shape in SHAPES]
        wholes = [('whole', whole, '', '', '') for whole in dict.fromkeys(
            key for row in everything for key in (row.symbol, row.conId))]
        questions += wholes
        questions += [(EVERY_PART, part, '', '', '') for _, whole, *_ in wholes for part in every_part(whole)]
        questions += list(dict.fromkeys((ONLY_VALID, name, venue, '', '') for row in everything
                                        for venue in merely_valid_on(row) for name in (row.symbol, row.conId)))
        questions += wholes
        for shape, question, exchange, universe, sec_type in questions:
            scope = held.get(universe, []) if universe else everything     # a name that is no universe's holds nothing
            expected = {row for row in scope if asked_for(row, question, exchange, sec_type)}
            for attempt in ('from the store', 'remembered'):
                answer = accessor.resolve_symbol(question, exchange=exchange, universe=universe, sec_type=sec_type)
                assert set(answer) == expected and len(answer) == len(expected), (
                    f'{question!r} (exchange {exchange!r}, type {sec_type!r}, universe {universe!r}), {attempt}: '
                    f'answered {[(r.conId, r.symbol, r.exchange, r.primaryExchange, r.secType) for r in answer]}; '
                    f'the rows asked for are '
                    f'{[(r.conId, r.symbol, r.exchange, r.primaryExchange, r.secType) for r in expected]}; '
                    f'stored: {[(r.conId, r.symbol, r.exchange, r.primaryExchange, r.secType) for r in scope]}')
            asked[(shape, 'a row' if expected else 'no row')] += 1
            event(f'{shape}: {"a row" if expected else "no row"}')
            for kind in kinds_of_part(question, tickers) if shape == EVERY_PART and type(question) is str else ():
                event(kind)
            if shape == ONLY_VALID and any(row.exchange == 'SMART' and exchange in merely_valid_on(row)
                                           for row in everything if names_the_row(row, question)):
                event(THROUGH_SMART)

    check()
    assert asked[(RIGHT, 'a row')] >= examples and asked[('whole', 'a row')] >= examples, asked
    assert asked[(RIGHT, 'no row')] == 0 and asked[('whole', 'no row')] == 0, asked
    for shape in NEAR_SHAPES:
        assert asked[(shape, 'no row')] >= examples // 2, f'{shape}: {asked[(shape, "no row")]} of {examples}'
    assert asked[(EVERY_PART, 'no row')] >= 5 * examples, asked     # the shortest conId alone has five parts
    assert asked[(ONLY_VALID, 'no row')] >= examples, asked


@st.composite
def catalogues_routed_through_smart(draw):
    """Instruments from the near pools, EVERY one stored the way IB hands back a US stock: routed
    through SMART, listed on the venue it drew (on none where IB leaves that blank), and valid on
    SMART, on its listing venue and on one to three FURTHER venues of the pool. So every row has
    a venue it is only valid on: that is the construction, not a draw. All of them are in
    `watch`, and up to three of them in `portfolio` as well."""
    rows = []
    for spec in draw(near_instruments()):
        elsewhere = [venue for venue in NEAR_VENUES if venue not in ('SMART', spec['primary'])]
        further = draw(st.lists(st.sampled_from(elsewhere), min_size=1, max_size=3, unique=True))
        listed = [spec['primary']] if spec['primary'] else []
        rows.append(dict(spec, exchange='SMART', valid=','.join(['SMART'] + listed + further)))
    return {'watch': rows, 'portfolio': draw(st.lists(st.sampled_from(rows), max_size=3))}


def test_for_all_rows_routed_through_smart_a_venue_they_are_only_valid_on_is_not_their_venue(db):
    """How many rows of a generated catalogue are routed through SMART is a draw. The property
    above reports it as an event, and a run of it can go by without ONE such row asked on a
    venue it is only valid on: over the Hypothesis seeds 1 to 60 a run asked between 0 and 166
    such questions, and under --hypothesis-seed=18 and 45 none - there, a catalogue that answers
    for a SMART-routed row on every venue it is valid on passes it. Here that shape is the
    construction: EVERY generated instrument is stored the way IB hands back a US stock
    (``catalogues_routed_through_smart``), so what this property catches does not depend on it.

    For ALL such catalogues and EVERY row of each - asked by its whole ticker, by its whole conId
    and as `TICKER.VENUE`, and by ticker and conId once more as its own security type within a
    universe that holds it; each twice, from the store and then from what the accessor remembers:
      - on EVERY venue the row is only valid on, the answer is exactly the stored rows of that
        name that are routed or listed THERE - another listing of that ticker, where one is
        stored - and never this row for being valid there;
      - on SMART and on its listing venue, asked before and after, the answer holds the row.

    The test counts what it asked. A conId is one instrument's, so a conId asked on a venue its
    row is only valid on has no row to answer it - and every example asks that, whatever was
    drawn: it is asserted, with the number of ticker questions that had no row either."""
    accessor = accessor_for(db)
    examples, asked = 100, collections.Counter()
    its_own, valid_only = 'its own venue', 'a venue it is only valid on'

    @settings(max_examples=examples, deadline=None)
    @given(universes=catalogues_routed_through_smart())
    def check(universes):
        held = {name: [definition(**spec) for spec in rows] for name, rows in universes.items()}
        accessor.library = MemoryStore(held)
        accessor.invalidate_resolver_cache()
        everything = held['watch'] + held['portfolio']
        for row in held['watch']:
            own = [venue for venue in dict.fromkeys((row.exchange, row.primaryExchange)) if venue]
            only_valid = merely_valid_on(row)
            assert row.exchange == 'SMART' and only_valid, f'not the construction: {row.exchange}, {row.validExchanges}'
            for venue in own + only_valid + own:                   # its own venues first and last: remembered
                within = dict(exchange=venue, sec_type=row.secType, universe='watch')
                for question, hints in ((row.symbol, dict(exchange=venue)), (row.conId, dict(exchange=venue)),
                                        (f'{row.symbol}.{venue}', {}), (row.symbol, within), (row.conId, within)):
                    name = question if type(question) is int else row.symbol
                    scope = held['watch'] if 'universe' in hints else everything
                    expected = {found for found in scope if asked_for(found, name, venue, hints.get('sec_type', ''))}
                    assert (row in expected) == (venue in own), (row, venue)       # the rule, for the row itself
                    for attempt in ('from the store', 'remembered'):
                        answer = accessor.resolve_symbol(question, **hints)
                        assert set(answer) == expected and len(answer) == len(expected), (
                            f'{question!r} {hints} ({attempt}), about the row {row.conId} {row.symbol!r} - routed '
                            f'through SMART, listed on {row.primaryExchange or "no venue"}, valid on '
                            f'{row.validExchanges}: answered '
                            f'{[(r.conId, r.symbol, r.exchange, r.primaryExchange) for r in answer]}; the rows asked '
                            f'for are {[(r.conId, r.symbol, r.exchange, r.primaryExchange) for r in expected]}')
                    asked[(its_own if venue in own else valid_only,
                           'by conId' if type(question) is int else 'by ticker',
                           'a row' if expected else 'no row')] += 1

    check()
    assert asked[(valid_only, 'by conId', 'a row')] == 0, asked
    assert asked[(valid_only, 'by conId', 'no row')] >= 2 * examples, asked      # bare and within, in EVERY example
    assert asked[(valid_only, 'by ticker', 'no row')] >= 3 * examples, asked     # 1261 or more under 60 seeds
    assert asked[(its_own, 'by conId', 'no row')] == asked[(its_own, 'by ticker', 'no row')] == 0, asked
    assert asked[(its_own, 'by conId', 'a row')] >= 4 * examples, asked          # SMART at least, before and after


def test_for_all_near_questions_what_is_resolved_and_ordered_is_the_ticker_and_exchange_typed(db):
    """The same through trader_service and the SDK, on the order path, for catalogues of stocks.
    IB lists every instrument drawn, stored or not, and answers a question with exactly what
    it states (``listed_exactly``), so anything near is production's own doing.

    For ALL such catalogues and, on each, one ticker question of every shape - right; a part
    of the ticker; the ticker a keystroke away; a part of the exchange; the exchange a keystroke
    away or one the instrument is only valid on; anything:
      - every row trader_service answers with, and every row the SDK resolves, has the WHOLE
        ticker typed and is routed or listed on the WHOLE exchange typed; the SDK resolves
        something exactly when some instrument is that;
      - IB is asked for the text and the exchange as typed, never for a neighbour;
      - an order is only ever for such an instrument, and carries the ticker typed; when
        exactly one instrument is that, the order goes out for it.
    And the same for EVERY proper part of every ticker IB lists, stored or not, typed with no
    exchange: which parts are typed is not a draw.

    The test counts what it asked and fails unless, for each near shape, most questions were
    ones no instrument answers to, and most right questions ended in an order. (How often the
    first word of a stored ticker, or four or more characters one starts with, was among the
    parts typed is reported as a Hypothesis event and not asserted: with forty catalogues a run
    without one is rare and possible. That every such part of the pool is typed in every run
    is the sweep's statement, below.)"""
    accessor = accessor_for(db)
    examples, asked = 40, collections.Counter()
    shapes = (RIGHT, NAME_PART, NAME_CHANGED, EXCHANGE_PART, EXCHANGE_CHANGED, ANYTHING)   # stocks: no type hint

    @settings(max_examples=examples, deadline=None)
    @given(data=st.data())
    def check(data):
        specs, universes = data.draw(near_catalogues(sec_types=('STK',)))
        accessor.library = MemoryStore({name: [definition(**spec) for spec in rows]
                                        for name, rows in universes.items()})
        accessor.invalidate_resolver_cache()
        listed = [(spec['con_id'], spec['symbol'], spec['exchange'], spec['primary']) for spec in specs]
        stored_tickers = {spec['symbol'] for held in universes.values() for spec in held}
        typed_as = [(shape, *data.draw(near_questions(specs, universes, shape, tickers_only=True))[:2])
                    for shape in shapes]
        typed_as += [(EVERY_PART, part, '') for ticker in dict.fromkeys(spec['symbol'] for spec in specs)
                     for part in near_parts(ticker)]
        for shape, text, exchange in typed_as:
            service = Service(accessor, ib=listed_exactly(*specs))     # one running service, a command at a time
            sdk = sdk_for(service)
            typed = {spec['con_id'] for spec in specs
                     if spec['symbol'] == text and exchange in ('', spec['exchange'], spec['primary'])}
            what = f'{text!r} on {exchange!r} (instruments: {listed})'

            served = service.resolve_symbol(text, exchange=exchange, sec_type='STK')
            resolved = sdk.resolve(text, exchange=exchange)
            for row in list(served) + list(resolved):
                assert row.symbol == text and exchange in ('', row.exchange, row.primaryExchange), (
                    f'{what}: answered with {(row.conId, row.symbol, row.exchange, row.primaryExchange)}')
            assert bool(resolved) == bool(typed), f'{what}: resolved {[row.conId for row in resolved]}'
            try:
                sdk.buy(text, quantity=140, market=True, exchange=exchange)
            except ValueError:
                pass                                               # a refusal is never the harm
            assert set(service.sent_conids()) <= typed, f'{what}: an order went out for {service.sent_conids()}'
            assert all(order['contract'].symbol == text for order in service.orders), what
            if len(typed) == 1:
                assert service.sent_conids() == sorted(typed), f'{what}: the one instrument typed was not ordered'
            assert set(service.asked_of_ib()) <= {(text, 'STK', exchange, '')}, (
                f'{what}: IB was asked {service.asked_of_ib()}')

            outcome = 'an order' if service.orders else 'nothing typed exists' if not typed else 'a refusal'
            asked[(shape, outcome)] += 1
            event(f'{shape}: {outcome}')
            for kind in kinds_of_part(text, stored_tickers) if shape == EVERY_PART else ():
                event(kind)

    with quiet_logs():                                             # the service logs every question it is put
        check()
    assert asked[(RIGHT, 'an order')] >= examples // 2, asked
    for shape in (NAME_PART, NAME_CHANGED, EXCHANGE_PART, EXCHANGE_CHANGED):
        assert asked[(shape, 'nothing typed exists')] >= examples // 2, (
            f'{shape}: {asked[(shape, "nothing typed exists")]} of {examples}')
    assert asked[(EVERY_PART, 'nothing typed exists')] >= examples, asked


@settings(max_examples=200, deadline=None)
@given(data=st.data())
def test_for_all_near_questions_a_universe_finds_a_row_only_by_its_whole_ticker_or_conid(data):
    """``Universe.find_symbol`` for ALL universes of near instruments and, about one held row of
    each: its ticker and its conId whole; a part of each; each a keystroke away; its conId
    typed as text; the number a held digit ticker spells, as an int; another field of the row;
    any ticker and any conId of the pools. A row is found exactly when one is named by the WHOLE
    text (its ticker) or the WHOLE int (its conId), and the row found is one of those.

    And EVERY proper part of the ticker and of the conId of EVERY held row is asked: which
    parts are asked is not a draw."""
    specs = data.draw(near_instruments())
    rows = [definition(**spec) for spec in data.draw(st.lists(st.sampled_from(specs), min_size=1, max_size=6))]
    about = data.draw(st.sampled_from(rows))
    universe, described = Universe('watch', rows), [(row.conId, row.symbol) for row in rows]
    tickers = {row.symbol for row in rows}
    for question in (
            about.symbol, about.conId,
            data.draw(some(near_parts(about.symbol) or near_changes(about.symbol))),
            data.draw(some(near_changes(about.symbol))),
            data.draw(some(as_numbers(near_parts(str(about.conId))))),
            data.draw(some(as_numbers(near_changes(str(about.conId))))),
            str(about.conId),
            data.draw(some([int(row.symbol) for row in rows if row.symbol.isdigit()] or [about.conId])),
            data.draw(some((about.exchange, about.currency, about.secType))),
            data.draw(some(NEAR_TICKERS)), data.draw(some(NEAR_CONIDS)),
            *[part for row in rows for part in every_part(row.symbol) + every_part(row.conId)]):
        found = universe.find_symbol(question)
        named = [row for row in rows if names_the_row(row, question)]
        assert (found is not None) == bool(named), f'{question!r} in {described}: found {found}'
        assert found is None or any(found is row for row in named), f'{question!r} in {described}: found {found}'
        for kind in kinds_of_part(question, tickers) if type(question) is str else ():
            event(kind)


# ---------------------------------------------------------------------------
# NEAR MISSES FOR THE WHOLE POOL: every text near every name, nothing drawn
# ---------------------------------------------------------------------------
#
# The properties above draw their catalogues, so what they catch is in the end
# a matter of what was drawn. These sweeps draw nothing. For each instrument of
# the pool stored ALONE beside a bystander, and for the whole pool stored
# together, they ask every text near its ticker - each proper part, each
# one-keystroke change - and every number near its conId; and for each venue
# and each security type of the pool, every text near it as the hint: the same
# questions in every run. A lookup that takes a first word, a prefix or a
# suffix of any length the pool reaches, an inner piece or a keystroke for the
# value answers one of them with a row - in every run, whatever the seed.

POOL_BYSTANDER = RY_TORONTO           # stored beside each instrument of the pool; near none of its names


def test_the_near_pool_holds_the_shapes_a_first_word_or_a_prefix_matcher_confuses():
    """What the generated properties and the sweeps can ask is decided by the pool, so the
    shapes that were once missing from it are pinned. (Then, the longest proper prefix of a
    pool ticker that anything could ask had three characters, and the first word of a ticker
    of two words was one drawn part among nine: a catalogue that read four or more characters
    as "starts with", or a first word as the ticker, passed every test in most runs.)"""
    words = {ticker: first_word(ticker) for ticker in NEAR_TICKERS if first_word(ticker)}
    assert any(word not in NEAR_TICKERS for word in words.values()), 'no first word that is no ticker of the pool'
    assert any(word in NEAR_TICKERS for word in words.values()), 'no first word that is a ticker of the pool'
    long_prefixes = {prefix for ticker in NEAR_TICKERS for prefix in proper_prefixes(ticker, at_least=4)}
    assert long_prefixes & set(NEAR_TICKERS), 'no prefix of four or more characters that is a ticker of the pool'
    assert {len(prefix) for prefix in long_prefixes - set(NEAR_TICKERS)} >= {5, 6}
    for ticker in NEAR_TICKERS:                                    # ... and every one of them is a part that is asked
        assert set(proper_prefixes(ticker)) <= set(near_parts(ticker)) and ticker not in near_parts(ticker)
        assert first_word(ticker) in (None, *near_parts(ticker))
    # the helpers that name and count them
    assert proper_prefixes('BRK B') == ['B', 'BR', 'BRK'] and proper_prefixes('GOOGL', at_least=4) == ['GOOG']
    assert proper_prefixes('JPM PRC', at_least=5) == ['JPM P', 'JPM PR'] and proper_prefixes('A') == []
    assert (first_word('BRK B'), first_word('JPM PRC'), first_word('GOOGL')) == ('BRK', 'JPM', None)
    assert kinds_of_part('BRK', {'BRK B', 'BHP'}) == [FIRST_WORD] and kinds_of_part('JPM', {'JPM PRC'}) == [FIRST_WORD]
    assert kinds_of_part('GOOG', {'GOOGL'}) == [LONG_PREFIX] and kinds_of_part('JPM PR', {'JPM PRC'}) == [LONG_PREFIX]
    assert kinds_of_part('GOOG', {'GOOGL', 'GOOG'}) == [] and kinds_of_part('GOO', {'GOOGL'}) == []
    assert kinds_of_part('BRK B', {'BRK B'}) == [] and kinds_of_part('B', {'BRK B'}) == []
    # the conIds: seven and eight of the nine digits of one are parts that are asked, and one is in the pool
    assert {1282219, 12822198} <= set(every_part(128221987)) and 12822198 in NEAR_CONIDS
    # the pool as ONE catalogue: an instrument per ticker, every conId different, and three numbers
    # are the ticker of one row and the conId of another
    pool = near_pool()
    assert [spec['symbol'] for spec in pool] == list(NEAR_TICKERS)
    assert len({spec['con_id'] for spec in pool}) == len(pool) and set(NEAR_CONIDS) < {spec['con_id'] for spec in pool}
    for number in (439, 4391, 1113):
        (as_conid,), (as_ticker,) = ([spec for spec in pool if spec['con_id'] == number],
                                     [spec for spec in pool if spec['symbol'] == str(number)])
        assert as_conid is not as_ticker


def test_nothing_near_a_ticker_or_a_conid_of_the_pool_names_its_row(db):
    """Every instrument of the pool - first stored ALONE beside a bystander, then with the
    whole pool in one catalogue - and about each: its ticker and its conId whole; EVERY text
    near the ticker (each proper part, each one-keystroke change); EVERY number near the
    conId; the conId spelled as a text (bare, with a leading zero, with a sign) and a ticker
    of digits read as an int; and the whole names once more.
    ``UniverseAccessor.resolve_symbol`` answers each
    with exactly the rows whose WHOLE ticker (a text) or WHOLE conId (an int) it is, and
    ``Universe.find_symbol`` finds that row or nothing. Stored alone, each is asked bare, on
    the instrument's route, on its listing venue, as its security type and within its
    universe: a hint narrows an answer and never widens what the text names.

    Stored alone, nothing near an instrument's names is answered at all. In the whole pool a
    near text that is itself a ticker of the pool finds THAT ticker's row and never the one
    it is near - `GOOG` is the GOOG row beside GOOGL, `JPM` the common stock beside JPM PRC -
    and a number typed as a text is the ticker it spells, never the row whose conId it is.

    Nothing is drawn: the same questions in every run, and a floor on how many is asserted."""
    accessor = accessor_for(db)
    pool, bystander = [definition(**spec) for spec in near_pool()], definition(**POOL_BYSTANDER)
    asked = collections.Counter()

    def sweep(stored_rows, about, layout):
        accessor.library = MemoryStore({'watch': stored_rows})
        accessor.invalidate_resolver_cache()
        universe = Universe('watch', stored_rows)
        wholes = [about.symbol, about.conId]
        near = near_texts(about.symbol) + as_numbers(near_texts(str(about.conId)))
        near += [str(about.conId), '0' + str(about.conId), '+' + str(about.conId)]     # its conId, spelled as a text
        near += [int(about.symbol)] if about.symbol.isdigit() else []                  # its ticker, read as a number
        every_hint = ({}, {'exchange': about.exchange}, {'exchange': about.primaryExchange},
                      {'sec_type': about.secType}, {'universe': 'watch'})
        for question in wholes + near + wholes:        # whole first: answered and remembered when the near ones come
            named = [row for row in stored_rows if names_the_row(row, question)]
            what = f'{question!r}, near {about.symbol!r} / {about.conId} ({layout})'
            for hints in every_hint if layout == 'alone' else ({},):
                answer = accessor.resolve_symbol(question, **hints)
                asked_exactly = [row for row in named
                                 if asked_for(row, question, hints.get('exchange', ''), hints.get('sec_type', ''))]
                assert answer == asked_exactly, (
                    f'{what} {hints}: answered with {[(row.conId, row.symbol) for row in answer]}')
            found = universe.find_symbol(question)
            assert found == (named[0] if named else None), f'{what}: found {found and (found.conId, found.symbol)}'
            assert len(named) == 1 if question in wholes else len(named) <= 1, what    # every name is ONE row's
            asked[(layout, 'whole' if question in wholes else 'near, a row' if named else 'near, no row')] += 1

    for about in pool:
        sweep([bystander, about], about, 'alone')
        sweep(pool, about, 'the whole pool')
    assert asked[('alone', 'near, a row')] == 0, 'the bystander is near an instrument of the pool'
    assert asked[('alone', 'whole')] == asked[('the whole pool', 'whole')] == 4 * len(pool)
    assert asked[('alone', 'near, no row')] >= 2000, asked
    assert asked[('the whole pool', 'near, a row')] >= 40 and asked[('the whole pool', 'near, no row')] >= 2000, asked


def test_nothing_near_the_venue_or_the_security_type_of_a_row_names_it(db):
    """The two hints, swept the same way: nothing drawn. For EVERY venue of the pool, an
    instrument routed there and one listed there (routed through SMART); for EVERY security
    type of the pool, an instrument of that type; each stored beside a bystander. Asked by
    ticker and by conId with every text NEAR the venue as the exchange - each proper part, each
    one-keystroke change - and with every text near the type as the security type, the
    catalogue answers with no row; with the venue or the type whole, with the row.

    `IBIS` does not find the instrument on IBIS2 nor `IBIS2` the one on IBIS, `SEHK` not the
    one on SEHKNTL (four of its seven characters), `ARCA` not the one on ARCAEDGE, `TSE` not
    the one on TSEJ; `OPT` does not find the IOPT nor `FUT` the CONTFUT - in every run.

    And a venue is the row's only as its route or its listing venue - not because the row is
    VALID there. For EVERY venue of the pool but SMART, three more instruments, each valid on
    that venue and neither routed nor listed there: one routed through SMART and listed on
    another venue of the pool (how a US stock is stored: SMART / NASDAQ, valid on ARCA and BATS
    too), one routed and listed on that other venue, and - with SMART as the venue it is only
    valid on - that directly routed one again; and Apple itself, on ARCA and on BATS. Asked by
    ticker and by conId on the venue it is only valid on, and with every text near that venue,
    each finds no row; on its route and on its listing venue, asked first and last, the row."""
    accessor = accessor_for(db)
    bystander = definition(**POOL_BYSTANDER)
    asked = collections.Counter()

    def sweep_only_valid(row, venue, what):
        accessor.library = MemoryStore({'watch': [bystander, row]})
        accessor.invalidate_resolver_cache()
        own = [own for own in dict.fromkeys((row.exchange, row.primaryExchange)) if own]
        assert venue in row.validExchanges.split(',') and venue not in own, (venue, what)
        for hint in own + [venue] + near_texts(venue) + [venue] + own:        # its own venues first: remembered
            expected = [row] if hint in own else []
            for question in (row.symbol, row.conId):
                answer = accessor.resolve_symbol(question, exchange=hint)
                assert answer == expected, (
                    f'{question!r} on {hint!r} ({what}; valid on {row.validExchanges}, routed {row.exchange}, listed '
                    f'{row.primaryExchange or "nowhere"}): answered with '
                    f'{[(found.conId, found.symbol, found.exchange, found.primaryExchange) for found in answer]}')
            asked[('only valid there', 'the row' if expected else 'no row',
                   'that venue' if hint == venue else 'its own venue' if hint in own else 'near that venue')] += 1

    def sweep(row, field, whole, what):
        accessor.library = MemoryStore({'watch': [bystander, row]})
        accessor.invalidate_resolver_cache()
        for hint in [whole] + near_texts(whole) + [whole]:         # whole first: answered and remembered
            expected = [row] if asked_for(row, row.symbol, **{field: hint}) else []
            for question in (row.symbol, row.conId):
                answer = accessor.resolve_symbol(question, **{field: hint})
                assert answer == expected, (
                    f'{question!r} with {field} {hint!r}, near {whole!r} ({what}): answered with '
                    f'{[(found.conId, found.symbol, found.exchange, found.secType) for found in answer]}')
            assert bool(expected) == (hint == whole), f'{hint!r} is near {whole!r} and is a venue of the row itself'
            asked[(field, 'the row' if expected else 'no row')] += 1

    for venue in NEAR_VENUES:
        sweep(definition(4036812, 'BHP', venue, '', 'AUD', valid=venue), 'exchange', venue, 'routed there')
        if venue != 'SMART':                                       # a listing venue is never SMART
            sweep(definition(4036812, 'BHP', 'SMART', venue, 'AUD', valid=f'SMART,{venue}'), 'exchange', venue,
                  'listed there')
    for sec_type in NEAR_TYPES:
        sweep(definition(700010, 'AAPL', 'SMART', '', 'USD', sec_type=sec_type,
                         multiplier='' if sec_type == 'STK' else '100'), 'sec_type', sec_type, 'of that type')
    assert asked[('exchange', 'the row')] == 2 * (2 * len(NEAR_VENUES) - 1), asked
    assert asked[('sec_type', 'the row')] == 2 * len(NEAR_TYPES), asked
    assert asked[('exchange', 'no row')] >= 1200 and asked[('sec_type', 'no row')] >= 200, asked

    listing_venues = [venue for venue in NEAR_VENUES if venue != 'SMART']
    for index, venue in enumerate(listing_venues):
        elsewhere = listing_venues[(index + 2) % len(listing_venues)]         # of another family: near no text asked
        sweep_only_valid(definition(4036812, 'BHP', 'SMART', elsewhere, 'AUD', valid=f'SMART,{elsewhere},{venue}'),
                         venue, 'routed through SMART')
        direct = definition(4036812, 'BHP', elsewhere, elsewhere, 'AUD', valid=f'{elsewhere},SMART,{venue}')
        sweep_only_valid(direct, venue, 'routed directly')
        sweep_only_valid(direct, 'SMART', 'routed directly, valid on SMART')
    for venue in ('ARCA', 'BATS'):                                 # ... and the US stock of the example above
        sweep_only_valid(definition(**AAPL_EVERYWHERE), venue, 'Apple: routed through SMART, listed on NASDAQ')
    sweeps = 3 * len(listing_venues) + 2
    assert asked[('only valid there', 'no row', 'that venue')] == 2 * sweeps, asked    # asked twice in every sweep
    assert asked[('only valid there', 'the row', 'its own venue')] == 2 * (4 * len(listing_venues) + 2 * 2), asked
    assert asked[('only valid there', 'no row', 'near that venue')] >= 1500, asked


def test_no_part_of_a_ticker_of_the_pool_is_resolved_or_ordered_as_that_ticker(db):
    """The same on the order path, for EVERY proper part of every ticker of the pool - first
    with that ticker stored alone beside a bystander, then with the whole pool stored, and in
    both answered whole first, so that the running service remembers it. IB lists the whole
    pool and answers a question with exactly what it states (``listed_exactly``), so anything
    near is production's own doing. For each part typed:
      - trader_service answers with the stored row whose WHOLE ticker it is, or with no row;
      - the SDK resolves it to the instrument of the pool whose whole ticker it is - from the
        catalogue, or from IB where the catalogue does not hold it - or to nothing;
      - the order typed with it goes out for that instrument and carries the text typed, or is
        refused and never reaches the order RPC;
      - IB is asked for the text as typed and for nothing else.
    `BRK` beside a stored BRK B is refused; `GOOG` beside a stored GOOGL is an order for GOOG;
    `JPM` beside a stored JPM PRC is an order for the common stock. Nothing is drawn."""
    accessor = accessor_for(db)
    specs = near_pool()
    by_ticker = {spec['symbol']: spec for spec in specs}
    asked = collections.Counter()

    def sweep(stored_specs, about, layout):
        accessor.library = MemoryStore({'watch': [definition(**spec) for spec in stored_specs]})
        accessor.invalidate_resolver_cache()
        assert accessor.resolve_symbol(about['symbol']) == [definition(**about)]   # answered whole, and remembered
        for part in near_parts(about['symbol']):
            service = Service(accessor, ib=listed_exactly(*specs, POOL_BYSTANDER))
            sdk = sdk_for(service)
            named = by_ticker.get(part)                            # the instrument whose WHOLE ticker the part is
            is_stored = named is not None and named in stored_specs
            what = f'{part!r}, a part of {about["symbol"]!r} ({layout})'
            served, resolved = service.resolve_symbol(part, sec_type='STK'), sdk.resolve(part)
            assert served == ([definition(**named)] if is_stored else []), (
                f'{what}: trader_service answered with {[(row.conId, row.symbol) for row in served]}')
            assert resolved == ([definition(**named)] if named else []), (
                f'{what}: the SDK resolved it to {[(row.conId, row.symbol) for row in resolved]}')
            if named:
                sdk.buy(part, quantity=140, market=True)
                assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
                    (named['con_id'], part)], f'{what}: sent {service.sent_conids()}'
            else:
                with pytest.raises(ValueError, match=f'Could not resolve symbol: {re.escape(part)}$'):
                    sdk.buy(part, quantity=140, market=True)
                assert service.orders == [], f'{what}: sent {service.sent_conids()}'
            assert set(service.asked_of_ib()) <= {(part, 'STK', '', '')}, (
                f'{what}: IB was asked {service.asked_of_ib()}')
            asked[(layout, 'an order' if named else 'refused')] += 1

    with quiet_logs():                                             # the service logs every question it is put
        for about in specs:
            sweep([POOL_BYSTANDER, about], about, 'alone')
            sweep(specs, about, 'the whole pool')
    assert asked[('alone', 'refused')] == asked[('the whole pool', 'refused')] >= 80, asked
    assert asked[('alone', 'an order')] == asked[('the whole pool', 'an order')] >= 20, asked


# ---------------------------------------------------------------------------
# LONG TICKERS: every length from eight characters to sixteen
# ---------------------------------------------------------------------------
#
# No ticker of the near pool is longer than `JPM PRC`, so nothing above asks for
# more than six characters of a ticker - and a lookup that reads a text of seven
# or more characters as "starts with" passed every test this file had.
# ``LONG_TICKERS`` (tests/catalogue_harness.py) has a ticker of one word of EVERY
# length from eight characters to sixteen, and tickers of several words between
# those lengths; `SCHW PRD` is IB's spelling of a preferred share, the others
# are constructed. They are swept as the near pool is, and nothing is drawn.
# Then the same for generated texts of sixteen characters, each cut to every
# length from two characters up. SIXTEEN characters is as far as "however long
# the part is" is shown: a lookup that changes its mind only for a longer
# ticker is not told apart by anything here.

def test_the_long_pool_reaches_every_length_up_to_sixteen_characters():
    """What the sweeps of this section can ask is decided by the pool, so its shape is pinned: a
    one-word ticker of every length from eight characters to sixteen; tickers of several words,
    one of them of three or more (its "all but the last word" is not its first word); for each,
    the part that is all of it but its last character; and a conId of ten digits."""
    assert MAX_TICKER == 16 and max(len(ticker) for ticker in NEAR_TICKERS) == 7     # ... where the near pool stops
    one_word = [ticker for ticker in LONG_TICKERS if ' ' not in ticker]
    several_words = [ticker for ticker in LONG_TICKERS if ' ' in ticker]
    assert [len(ticker) for ticker in one_word] == list(range(8, MAX_TICKER + 1))
    assert {len(ticker) for ticker in several_words} >= {8, MAX_TICKER} and 'SCHW PRD' in several_words
    assert any(ticker.count(' ') >= 2 and ticker.rsplit(' ', 1)[0] != first_word(ticker) for ticker in several_words)
    assert len(set(LONG_TICKERS)) == len(LONG_TICKERS) == 15
    for ticker in LONG_TICKERS:
        assert set(proper_prefixes(ticker)) <= set(near_parts(ticker)) and ticker not in near_parts(ticker)
        assert set(proper_suffixes(ticker)) <= set(near_parts(ticker))
        assert ticker[:-1].strip() in near_parts(ticker) and ticker[1:].strip() in near_parts(ticker)
    assert {len(ticker) - 1 for ticker in one_word} == set(range(7, MAX_TICKER))     # seven of eight ... fifteen
    # the helpers that cut them
    assert cuts('AB CD') == ['A', 'AB', 'AB C', 'AB CD'] and cuts('AB CD', at_least=3) == ['AB C', 'AB CD']
    assert cuts(LONG_WORD, at_least=8) == one_word and cuts(LONG_WORDS, at_least=8) == several_words
    assert len(LONG_WORD) == len(LONG_WORDS) == len(set(LONG_WORD)) == MAX_TICKER
    assert proper_suffixes('JPM PRC') == ['C', 'RC', 'PRC', 'M PRC', 'PM PRC']
    assert proper_suffixes('GOOGL', at_least=4) == ['OOGL'] and proper_suffixes('A') == []
    # the long pool as ONE catalogue: an instrument per ticker, every conId different, one of ten digits
    pool = long_pool()
    assert [spec['symbol'] for spec in pool] == list(LONG_TICKERS)
    assert len({spec['con_id'] for spec in pool}) == len(pool)
    assert pool[0]['con_id'] == LONGEST_CONID == 2 ** 31 - 1 and len(str(LONGEST_CONID)) == 10
    assert all(len(str(spec['con_id'])) == 9 for spec in pool[1:])
    assert not {POOL_BYSTANDER['symbol'], str(POOL_BYSTANDER['con_id'])} & {
        near for spec in pool for near in near_texts(spec['symbol']) + near_texts(str(spec['con_id']))}


def test_nothing_near_a_long_ticker_or_its_conid_names_its_row(db):
    """The sweep of the near pool, for tickers of EVERY length from eight characters to sixteen
    (``LONG_TICKERS``). Each is first stored ALONE beside a bystander, then with the whole long
    pool in one catalogue, and about each is asked: its ticker and its conId whole; EVERY text
    near the ticker (each proper part, each one-keystroke change); EVERY number near the conId;
    the conId spelled as a text; and the whole names once more.
    ``UniverseAccessor.resolve_symbol`` answers each with exactly the rows whose WHOLE ticker (a
    text) or WHOLE conId (an int) it is, and ``Universe.find_symbol`` finds that row or
    nothing. Stored alone, each is asked bare, on the instrument's route, on its listing venue,
    as its security type, within its universe and for the first row only.

    So seven of the eight characters of a ticker find no row, and neither do fifteen of
    sixteen, the last fifteen, or any piece between; the sixteen and one more find none; nine
    of the ten digits of the longest conId find none. In the whole pool every cut is the
    beginning of the longer cuts, and a part that is itself a ticker of the pool finds THAT
    ticker's row - never the longer one it starts, and never both.

    Nothing is drawn: the same questions in every run, a floor on how many is asserted, and so
    is that a proper prefix of every length from seven characters to fifteen was among them."""
    accessor = accessor_for(db)
    pool, bystander = [definition(**spec) for spec in long_pool()], definition(**POOL_BYSTANDER)
    asked, prefixes_asked, digits_asked = collections.Counter(), set(), set()

    def sweep(stored_rows, about, layout):
        accessor.library = MemoryStore({'watch': stored_rows})
        accessor.invalidate_resolver_cache()
        universe = Universe('watch', stored_rows)
        wholes = [about.symbol, about.conId]
        near = near_texts(about.symbol) + as_numbers(near_texts(str(about.conId))) + [str(about.conId)]
        every_hint = ({}, {'exchange': about.exchange}, {'exchange': about.primaryExchange},
                      {'sec_type': about.secType}, {'universe': 'watch'}, {'first_only': True})
        for question in wholes + near + wholes:        # whole first: answered and remembered when the near ones come
            named = [row for row in stored_rows if names_the_row(row, question)]
            what = f'{question!r}, near {about.symbol!r} / {about.conId} ({layout})'
            for hints in every_hint if layout == 'alone' else ({},):
                answer = accessor.resolve_symbol(question, **hints)
                asked_exactly = [row for row in named
                                 if asked_for(row, question, hints.get('exchange', ''), hints.get('sec_type', ''))]
                assert answer == asked_exactly, (
                    f'{what} {hints}: answered with {[(row.conId, row.symbol) for row in answer]}')
            found = universe.find_symbol(question)
            assert found == (named[0] if named else None), f'{what}: found {found and (found.conId, found.symbol)}'
            assert len(named) == 1 if question in wholes else len(named) <= 1, what    # every name is ONE row's
            asked[(layout, 'whole' if question in wholes else 'near, a row' if named else 'near, no row')] += 1
            if type(question) is str and question in proper_prefixes(about.symbol):
                prefixes_asked.add(len(question))
            if type(question) is int and str(about.conId).startswith(str(question)) and question != about.conId:
                digits_asked.add(len(str(question)))

    for about in pool:
        sweep([bystander, about], about, 'alone')
        sweep(pool, about, 'the whole pool')
    assert asked[('alone', 'near, a row')] == 0, 'the bystander is near an instrument of the long pool'
    assert asked[('alone', 'whole')] == asked[('the whole pool', 'whole')] == 4 * len(pool)
    assert asked[('alone', 'near, no row')] >= 4000, asked
    assert asked[('the whole pool', 'near, a row')] >= 40 and asked[('the whole pool', 'near, no row')] >= 4000, asked
    assert prefixes_asked >= set(range(7, MAX_TICKER)), sorted(prefixes_asked)       # seven characters ... fifteen
    assert digits_asked >= set(range(7, 10)), sorted(digits_asked)                   # ... and nine of ten digits


def test_no_beginning_or_end_of_a_long_ticker_is_resolved_or_ordered_as_that_ticker(db):
    """The same on the order path, for EVERY proper prefix and EVERY proper suffix of every
    ticker of the long pool - the two shapes a "starts with" or an "ends with" anywhere between
    the command and the catalogue would confuse - with that ticker stored alone beside a
    bystander and answered whole first, so that the running service remembers it. IB lists the
    whole long pool and answers a question with exactly what it states (``listed_exactly``).
    For each text typed:
      - trader_service answers with no row;
      - the SDK resolves it to the instrument of the pool whose WHOLE ticker it is - from IB:
        every cut is the beginning of the longer cuts - or to nothing;
      - the order typed with it goes out for that instrument and carries the text typed, or is
        refused and never reaches the order RPC;
      - IB is asked for the text as typed and for nothing else.
    `SCHW PR` beside a stored `SCHW PRD` is refused; fifteen of the sixteen characters of the
    longest ticker are an order for the fifteen-character ticker IB lists, and never one for
    the stored sixteen. Nothing is drawn."""
    accessor = accessor_for(db)
    specs = long_pool()
    by_ticker = {spec['symbol']: spec for spec in specs}
    asked = collections.Counter()
    with quiet_logs():                                             # the service logs every question it is put
        for about in specs:
            accessor.library = MemoryStore({'watch': [definition(**POOL_BYSTANDER), definition(**about)]})
            accessor.invalidate_resolver_cache()
            assert accessor.resolve_symbol(about['symbol']) == [definition(**about)]   # answered whole, and remembered
            ticker, ends = about['symbol'], proper_suffixes(about['symbol'])
            for part in proper_prefixes(ticker) + ends:
                service = Service(accessor, ib=listed_exactly(*specs, POOL_BYSTANDER))
                sdk = sdk_for(service)
                named = by_ticker.get(part)                        # the instrument whose WHOLE ticker the part is
                what = f'{part!r}, a part of the stored {about["symbol"]!r}'
                served, resolved = service.resolve_symbol(part, sec_type='STK'), sdk.resolve(part)
                assert served == [], (
                    f'{what}: trader_service answered with {[(row.conId, row.symbol) for row in served]}')
                assert resolved == ([definition(**named)] if named else []), (
                    f'{what}: the SDK resolved it to {[(row.conId, row.symbol) for row in resolved]}')
                if named:
                    sdk.buy(part, quantity=140, market=True)
                    assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
                        (named['con_id'], part)], f'{what}: sent {service.sent_conids()}'
                else:
                    with pytest.raises(ValueError, match=f'Could not resolve symbol: {re.escape(part)}$'):
                        sdk.buy(part, quantity=140, market=True)
                    assert service.orders == [], f'{what}: sent {service.sent_conids()}'
                assert set(service.asked_of_ib()) <= {(part, 'STK', '', '')}, (
                    f'{what}: IB was asked {service.asked_of_ib()}')
                asked['an order' if named else 'refused'] += 1
                asked['seven or more characters it starts with'] += part in proper_prefixes(ticker, at_least=7)
                asked['seven or more characters it ends with'] += part in ends and len(part) >= 7
    assert asked['refused'] >= 240 and asked['an order'] >= 50, asked
    assert asked['seven or more characters it starts with'] >= 60, asked
    assert asked['seven or more characters it ends with'] >= 60, asked


def test_no_part_of_a_ticker_with_a_mark_in_it_is_resolved_or_ordered_as_that_ticker(db):
    """The order-path sweep, for the tickers with a mark in them: `BA.`, `BT.A` and `RCI.B`, and
    the ten constructed ones with a hyphen, an ampersand, a slash, a plus sign or an underscore -
    each stored alone beside a bystander and answered whole first (a dotted one on its exchange),
    so that the running service remembers it. IB lists nothing near them. For EVERY proper part
    typed - of a dotted ticker, every part without a dot: typed bare, a text with a dot is the
    catalogue's `TICKER.EXCHANGE` - trader_service answers with no row, the SDK resolves
    nothing, the order is refused and never reaches the order RPC, and IB is asked for the part
    as typed and for nothing else. Nothing is drawn."""
    accessor = accessor_for(db)
    asked = collections.Counter()
    with quiet_logs():                                             # the service logs every question it is put
        for about in list(DOTTED) + marked_pool():
            ticker, venue = about['symbol'], about['primary'] if '.' in about['symbol'] else ''
            accessor.library = MemoryStore({'watch': [definition(**POOL_BYSTANDER), definition(**about)]})
            accessor.invalidate_resolver_cache()
            assert accessor.resolve_symbol(ticker, exchange=venue) == [definition(**about)]   # answered, and remembered
            for part in [part for part in near_parts(ticker) if '.' not in part]:
                service = Service(accessor, ib=listed_exactly(about, POOL_BYSTANDER))
                sdk = sdk_for(service)
                what = f'{part!r}, a part of the stored {ticker!r}'
                served, resolved = service.resolve_symbol(part, sec_type='STK'), sdk.resolve(part)
                assert served == [], (
                    f'{what}: trader_service answered with {[(row.conId, row.symbol) for row in served]}')
                assert resolved == [], f'{what}: the SDK resolved it to {[(row.conId, row.symbol) for row in resolved]}'
                with pytest.raises(ValueError, match=f'Could not resolve symbol: {re.escape(part)}$'):
                    sdk.buy(part, quantity=140, market=True)
                assert service.orders == [], f'{what}: sent {service.sent_conids()}'
                assert set(service.asked_of_ib()) == {(part, 'STK', '', '')}, (
                    f'{what}: IB was asked {service.asked_of_ib()}')
                asked['a part'] += 1
                asked['before the mark'] += part in (before_the_dot(ticker), 'BF')
    assert asked['before the mark'] == len(DOTTED) + len(MARKED_TICKERS) and asked['a part'] >= 75, asked


def test_no_part_of_a_held_ticker_is_traded_from_its_remembered_contract(db):
    """The SDK's memory of held positions, swept. It is asked before the catalogue, so nothing a
    catalogue sweep finds reaches it. For EVERY ticker of the near pool, every dotted and every
    marked ticker and every ticker of the long pool - held and remembered, alone, with the
    catalogue empty and IB listing nothing - `buy PART` for every proper part of it is refused,
    IB is asked for the part as typed, and nothing reaches the order RPC. (Of a long ticker,
    every beginning and every end; of a dotted one, every part without a dot.) No part of a
    held ticker - its first word, the text before its dot or any other mark, fifteen of its
    sixteen characters - is traded from the remembered contract; the whole ticker, typed last,
    is, and neither the catalogue nor IB is asked about it. Nothing is drawn."""
    accessor = accessor_for(db)
    accessor.library = MemoryStore({})
    held_tickers = list(NEAR_TICKERS) + [spec['symbol'] for spec in DOTTED] + list(MARKED_TICKERS) + list(LONG_TICKERS)
    asked = collections.Counter()
    with quiet_logs():                                             # the service logs every question it is put
        for index, ticker in enumerate(held_tickers):
            service = Service(accessor)                            # an IB that lists nothing
            sdk = sdk_for(service)
            holding = Contract(conId=61000007 + 104729 * index, symbol=ticker, secType='STK', exchange='NYSE',
                               currency='USD')
            sdk._contract_map[ticker] = sdk._to_contract(holding)   # what portfolio() keeps for the row
            parts = (proper_prefixes(ticker) + proper_suffixes(ticker) if ticker in LONG_TICKERS
                     else [part for part in near_parts(ticker) if '.' not in part])
            for part in parts:
                refusal = refused(lambda: sdk.buy(part, quantity=140, market=True))
                assert service.orders == [], (f'`buy {part}` beside a held {ticker!r} was traded from the remembered '
                                              f'contract: an order for conId {service.sent_conids()}')
                assert refusal == f'Could not resolve symbol: {part}'
                asked['a part'] += 1
                asked['seven or more characters it starts with'] += part in proper_prefixes(ticker, at_least=7)
                asked['a first word, or the text before a mark'] += part in (
                    first_word(ticker), before_the_dot(ticker)) or (ticker in MARKED_TICKERS and part == 'BF')
            assert set(service.asked_of_ib()) == {(part, 'STK', '', '') for part in parts}
            asked_the_catalogue = len(service.local_questions)
            sdk.sell(ticker, quantity=25, market=True)
            assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
                (holding.conId, ticker)]
            assert len(service.local_questions) == asked_the_catalogue, f'the held {ticker!r} was resolved again'
    assert asked['a part'] >= 480 and asked['seven or more characters it starts with'] >= 60, asked
    assert asked['a first word, or the text before a mark'] == 3 + len(DOTTED) + len(MARKED_TICKERS) + 6, asked


def typed_texts_of(ticker: str) -> list:
    """What the order-path sweeps type of a ticker with a dot: every piece its dots cut it into, every proper
    beginning and every proper end of it - the texts that a lookup which gives a dot a meaning, a "starts
    with" or an "ends with" anywhere between the command and the catalogue would take for the ticker."""
    return list(dict.fromkeys(dot_pieces(ticker) + proper_prefixes(ticker) + proper_suffixes(ticker)))


def test_no_piece_beginning_or_end_of_a_dotted_ticker_of_any_size_is_resolved_or_ordered_as_that_ticker(db):
    """The order-path sweep for a ticker with a dot of ANY size: `MAERSK.B`, `ALIV.SDB`, `BCE.PR.A` and the 41
    constructed tickers of ``DOTTED_TICKERS`` (a root of every length from one character to fifteen, every
    number of characters after the dot from none to fourteen, two dots and three; none longer than sixteen
    characters). Each is stored alone beside a bystander and answered whole on its exchange first, so that the
    running service remembers it. IB lists nothing near it (``listed_exactly``).

    Typed: every piece the ticker's dots cut it into, every proper beginning and every proper end of it -
      - bare, where the text has no dot (typed bare, a text with a dot is the catalogue's `TICKER.EXCHANGE`);
      - WITH each exchange the stored ticker answers on - its route and its listing venue - the dot and all.
        There the stored row is the one row the exchange leaves, and it would pass the SDK's own listing
        check, which looks at the venue and never at the symbol.
    Each way trader_service answers with no row, the SDK resolves nothing, the order is refused and never
    reaches the order RPC, and the catalogue and IB are asked for the text as typed, on the exchange typed, and
    for nothing else.

    And the other way round, for every beginning of the ticker that ends before one of its dots: where the
    row STORED is one whose ticker is that text (`ABC` stored, `ABC.DE.F` typed on its exchange), the same -
    no row, nothing resolved, the order refused, and only the text as typed asked for. Nothing is drawn; the
    test counts what it typed, and how often that was the text before a dot."""
    accessor = accessor_for(db)
    asked = collections.Counter()

    def nothing_is_resolved_or_ordered(text, exchange, what, listed):
        """One order, `buy TEXT` on ``exchange``, through the SDK: what went out, what it was refused with, and
        what the SDK asked on the way - trader_service once, for the text as typed, and was answered with no
        row; then IB once, for the same."""
        service = Service(accessor, ib=listed_exactly(listed, POOL_BYSTANDER))     # IB lists what is stored, only
        refusal = refused(lambda: sdk_for(service).buy(text, quantity=140, market=True, exchange=exchange))
        assert service.orders == [], f'{what}: sent {service.sent_conids()}'
        assert refusal == f'Could not resolve symbol: {text}', what                # ... what resolving nothing says
        assert service.local_questions == [(text, exchange, '', 'STK')], (
            f'{what}: the catalogue was asked {service.local_questions}')
        assert service.local_answers == [[]], f'{what}: trader_service answered with {service.local_answers}'
        assert service.asked_of_ib() == [(text, 'STK', exchange, '')], f'{what}: IB was asked {service.asked_of_ib()}'

    with quiet_logs():                                             # the service logs every question it is put
        for about in list(LONGER_DOTTED) + dotted_pool():
            ticker, venues = about['symbol'], venues_of(about)
            accessor.library = MemoryStore({'watch': [definition(**POOL_BYSTANDER), definition(**about)]})
            accessor.invalidate_resolver_cache()
            for venue in venues:
                assert accessor.resolve_symbol(ticker, exchange=venue) == [definition(**about)]   # ... and remembered
            for text in typed_texts_of(ticker):
                for exchange in ([''] if '.' not in text else []) + venues:
                    way = ('bare' if not exchange else 'on its listing venue' if exchange == venues[-1]
                           else 'on its route')
                    nothing_is_resolved_or_ordered(
                        text, exchange, f'{text!r} on {exchange!r}, a part of the stored {ticker!r}', listed=about)
                    asked[way] += 1
                    asked[('before a dot', way)] += text in stems(ticker)
            for stem in stems(ticker):
                only_the_stem = dict(about, symbol=stem)
                accessor.library = MemoryStore({'watch': [definition(**POOL_BYSTANDER), definition(**only_the_stem)]})
                accessor.invalidate_resolver_cache()
                for venue in venues:
                    assert accessor.resolve_symbol(stem, exchange=venue) == [definition(**only_the_stem)]
                    nothing_is_resolved_or_ordered(
                        ticker, venue, f'{ticker!r} on {venue!r}, where only {stem!r} is stored', listed=only_the_stem)
                asked['only the text before a dot stored'] += 1
    # 43 texts of the three named tickers and 810 of the constructed ones; 19 + 377 of them have no dot
    assert (asked['on its listing venue'], asked['bare']) == (43 + 810, 19 + 377), asked
    # ... and once more on the route, for the tickers that are routed through SMART and listed elsewhere:
    # `BCE.PR.A`, and twenty of the constructed ones
    assert asked['on its route'] == sum(len(typed_texts_of(spec['symbol'])) for spec in (
        *LONGER_DOTTED, *dotted_pool()) if len(venues_of(spec)) == 2) == 15 + 396, asked
    assert sum(len(venues_of(spec)) == 2 for spec in dotted_pool()) == 20
    # a stem for every dot: 4 + 51; the 3 + 41 that end before a ticker's FIRST dot have no dot themselves
    assert (asked[('before a dot', 'on its listing venue')], asked[('before a dot', 'bare')]) == (4 + 51, 3 + 41), asked
    assert asked['only the text before a dot stored'] == 4 + 51, asked


def test_no_piece_beginning_or_end_of_a_held_dotted_ticker_of_any_size_is_traded_from_its_remembered_contract(db):
    """The SDK's memory of held positions, swept for a ticker with a dot of ANY size - the same 44 tickers.
    Each is held alone beside AMD, on the exchange it is listed on, and remembered - by ``portfolio()``, the
    writer of that memory - with the catalogue empty and IB listing nothing. `buy TEXT` for every piece its
    dots cut it into, every proper beginning and every proper end:
      - bare, where the text has no dot;
      - WITH the exchange the position is held on, the dot and all - a hint the remembered contract
        satisfies: the SDK's check of a remembered contract looks at the venue and never at the symbol.
    Each is refused, nothing reaches the order RPC, and IB is asked for the text as typed, on the exchange
    typed. The whole ticker, typed last on its exchange, is traded from the remembered contract, and neither
    the catalogue nor IB is asked about it.

    And the other way round, for every beginning of the ticker that ends before one of its dots: where the
    position HELD is one whose ticker is that text (`ABC` held, `ABC.DE.F` typed on the exchange it is held
    on), the order is refused and nothing is sent - a held ticker is not the text before a dot of the text
    typed. Nothing is drawn."""
    accessor = accessor_for(db)
    accessor.library = MemoryStore({})
    asked = collections.Counter()
    with quiet_logs():                                             # the service logs every question it is put
        for about in list(LONGER_DOTTED) + dotted_pool():
            ticker, held_on = about['symbol'], venues_of(about)[-1]
            service, sdk = holding_sdk(accessor, dict(about, primary=held_on))           # an IB that lists nothing
            typed = [(text, exchange) for text in typed_texts_of(ticker)
                     for exchange in ([''] if '.' not in text else []) + [held_on]]
            for text, exchange in typed:
                way = 'with its exchange' if exchange else 'bare'
                refusal = refused(lambda: sdk.buy(text, quantity=140, market=True, exchange=exchange))
                assert service.orders == [], (
                    f'`buy {text}` on {exchange!r} beside a held {ticker!r} was traded from the remembered '
                    f'contract: an order for conId {service.sent_conids()}')
                assert refusal == f'Could not resolve symbol: {text}', (text, exchange, ticker)
                asked[way] += 1
                asked[('before a dot', way)] += text in stems(ticker)
            assert set(service.asked_of_ib()) == {(text, 'STK', exchange, '') for text, exchange in typed}
            beyond = set(service.local_questions) - {(text, exchange, '', 'STK') for text, exchange in typed}
            assert not beyond, (f'beside a held {ticker!r} the catalogue was asked for more than the texts typed: '
                                f'{sorted(beyond)}')
            assert len(set(service.local_questions)) == len(typed)
            asked_the_catalogue = len(service.local_questions)
            sdk.sell(ticker, quantity=25, market=True, exchange=held_on)
            assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
                (about['con_id'], ticker)]
            assert len(service.local_questions) == asked_the_catalogue, f'the held {ticker!r} was resolved again'
            for stem in stems(ticker):
                service, sdk = holding_sdk(accessor, dict(about, symbol=stem, primary=held_on))
                refusal = refused(lambda: sdk.buy(ticker, quantity=140, market=True, exchange=held_on))
                assert service.orders == [], (
                    f'`buy {ticker}` on {held_on!r} beside a held {stem!r} was traded from the remembered '
                    f'contract: an order for conId {service.sent_conids()}')
                assert refusal == f'Could not resolve symbol: {ticker}', (ticker, stem)
                assert service.asked_of_ib() == [(ticker, 'STK', held_on, '')]
                assert service.local_questions == [(ticker, held_on, '', 'STK')], (
                    f'beside a held {stem!r} the catalogue was asked {service.local_questions}')
                asked['only the text before a dot held'] += 1
    assert (asked['with its exchange'], asked['bare']) == (43 + 810, 19 + 377), asked
    assert (asked[('before a dot', 'with its exchange')], asked[('before a dot', 'bare')]) == (4 + 51, 3 + 41), asked
    assert asked['only the text before a dot held'] == 4 + 51, asked


def test_no_text_before_a_dot_of_a_held_dotted_ticker_of_any_size_is_stopped_closed_or_protected_as_it(db, capsys):
    """The three OTHER readers of a holding by its ticker, swept for a ticker with a dot of any size:
    ``place_protective_order`` (the SDK's memory of held positions), ``close_position`` / `mmr close` and `mmr
    protect` (the rows ``portfolio()`` shows). The examples above ask them for `MAERSK`, six characters; a
    reader that takes the text before the dot for the holding from SEVEN characters on is not told apart by
    those. So: the same 44 tickers, each held alone beside AMD - 140 shares - with the catalogue empty and IB
    listing nothing; and for EVERY beginning of the held ticker that ends before one of its dots - one
    character to fifteen before the first dot, and the text before the second dot and the third:
      - a stop for it, bare (where it has no dot) and on the exchange the position is held on, is not sent,
        and the answer says it never was;
      - ``close_position`` finds no position for it, and `mmr close TEXT --yes` no open position;
      - `mmr protect TEXT --stop 64.5` finds no open position;
    and nothing reaches an order RPC: not a stop on, and not a sale of, the neighbour's 140 shares. The held
    ticker, typed whole last, is closed - one market SELL of all 140 on the held contract.

    And the other way round: where the position held is one whose ticker is that beginning, the dotted ticker
    typed on its exchange gets no stop, and is not closed or protected as that holding. Nothing is drawn."""
    from trader import mmr_cli
    parser = mmr_cli.build_parser()
    accessor = accessor_for(db)
    accessor.library = MemoryStore({})
    asked, lengths = collections.Counter(), set()

    def nothing_is_stopped_closed_or_protected(service, sdk, text, exchanges, beside):
        for exchange in exchanges:
            stop = sdk.place_protective_order(text, 'SELL', quantity=140, order_type='STP', aux_price=37.25,
                                              exchange=exchange)
            assert service.orders == [], (
                f'a stop for {text!r} on {exchange!r} {beside} was placed on conId {service.sent_conids()}')
            assert not stop.is_success() and stop.not_submitted and f'Could not resolve symbol {text}' in stop.error
        closed = sdk.close_position(text)
        assert service.orders == [], (
            f'close_position({text!r}) {beside} sold '
            f'{[(order["contract"].symbol, order["quantity"]) for order in service.orders]}')
        assert not closed.is_success() and closed.error == f'No position for {text}'
        for argv, said in ((('close', text, '--yes'), f'{text}: no open position'),
                           (('protect', text, '--stop', '64.5'), f'{text}: no open position found')):
            out = run_cli(sdk, capsys, *argv, parser=parser)
            assert service.orders == [], (
                f'`mmr {" ".join(argv)}` {beside} sent '
                f'{[(order["contract"].symbol, order["quantity"]) for order in service.orders]}')
            assert said in out, out

    with quiet_logs():                                             # the service logs every question it is put
        for about in list(LONGER_DOTTED) + dotted_pool():
            ticker, held_on = about['symbol'], venues_of(about)[-1]
            service, sdk = holding_sdk(accessor, dict(about, primary=held_on))           # an IB that lists nothing
            for stem in stems(ticker):
                nothing_is_stopped_closed_or_protected(
                    service, sdk, stem, ([''] if '.' not in stem else []) + [held_on], f'beside a held {ticker!r}')
                asked['the text before a dot'] += 1
                lengths.add(len(stem))
            run_cli(sdk, capsys, 'close', ticker, '--yes', parser=parser)
            assert [(order['contract'].conId, order['contract'].symbol, order['action'], order['quantity'],
                     order['market_order']) for order in service.orders] == [
                (about['con_id'], ticker, 'SELL', 140.0, True)], f'`mmr close {ticker} --yes`'
            for stem in stems(ticker):
                service, sdk = holding_sdk(accessor, dict(about, symbol=stem, primary=held_on))
                nothing_is_stopped_closed_or_protected(service, sdk, ticker, [held_on], f'beside a held {stem!r}')
                asked['only the text before a dot held'] += 1
    assert asked['the text before a dot'] == asked['only the text before a dot held'] == 4 + 51, asked
    assert lengths >= set(range(1, 16)), sorted(lengths)                            # one character ... fifteen


# ... and the OTHER marks, with what is the ticker's own typed beside the text. A first word (`BRK` of `BRK B`),
# the text before a hyphen or a slash (`BF` of `BF-B`), a beginning (`GOOG` of `GOOGL`, `SCHW PR` of `SCHW PRD`):
# the examples and the sweeps above type them BARE on the order path and beside a held position. The SDK's check
# of a remembered contract, and of a catalogue row, looks at the venue, the currency and the security type typed
# and never at the symbol - so a reader that takes the first word for the ticker only when an exchange is stated
# (`buy BRK --exchange NYSE` beside a held, or a stored, `BRK B`) is the same mistake as the one with the dot,
# and typing the text bare does not tell it apart.

MARKED = {spec['symbol']: spec for spec in marked_pool()}
NEAR_ON_ITS_EXCHANGE = [(BRK_B, 'BRK'), (JPM_PRC, 'JPM'), (SCHW_PRD, 'SCHW'), (SCHW_PRD, 'SCHW PR'), (GOOGL, 'GOOG'),
                        (MARKED['BF-B'], 'BF'), (MARKED['BF/B'], 'BF'), (MARKED['BF&'], 'BF')]
NEAR_ON_ITS_EXCHANGE_IDS = [f'{typed} on {held["primary"]} beside {held["symbol"]}'
                            for held, typed in NEAR_ON_ITS_EXCHANGE]


def test_the_texts_typed_on_the_exchange_of_a_ticker_they_are_near_are_first_words_and_beginnings():
    """What the two tests below can ask is decided by this list, so it is pinned: the first word of a class
    share and of a preferred share, the first word and seven of the eight characters of a longer preferred,
    four of five characters, and the text before a hyphen, before a slash and before an ampersand at the end -
    each a proper beginning of the ticker it is typed beside, and none with a dot."""
    assert NEAR_ON_ITS_EXCHANGE_IDS == [
        'BRK on NYSE beside BRK B', 'JPM on NYSE beside JPM PRC', 'SCHW on NYSE beside SCHW PRD',
        'SCHW PR on NYSE beside SCHW PRD', 'GOOG on NASDAQ beside GOOGL', 'BF on NYSE beside BF-B',
        'BF on NYSE beside BF/B', 'BF on NYSE beside BF&']
    for held, typed in NEAR_ON_ITS_EXCHANGE:
        assert typed in proper_prefixes(held['symbol']) and '.' not in held['symbol']
        assert venues_of(held) == ['SMART', held['primary']] and held['currency'] == 'USD'
    assert [first_word(held['symbol']) == typed for held, typed in NEAR_ON_ITS_EXCHANGE] == [
        True, True, True, False, False, False, False, False]
    assert len({held['con_id'] for held, _ in NEAR_ON_ITS_EXCHANGE} | {AMD['con_id']}) == 8


@pytest.mark.parametrize('held,typed', NEAR_ON_ITS_EXCHANGE, ids=NEAR_ON_ITS_EXCHANGE_IDS)
def test_a_text_near_a_stored_ticker_typed_on_that_tickers_exchange_is_not_ordered_as_it(db, held, typed):
    """One ticker is stored beside AMD and IB lists those two and nothing else. A text that is only near the
    stored ticker - its first word, the text before its mark, all but its last character - is typed WITH what
    is the stored ticker's own: on its route (SMART), on its listing venue, on that venue in its currency, and
    in its currency alone - so that the stored neighbour is the one row the hint leaves.

    The running service has answered the stored ticker and remembers it. For the text typed, each of the four
    ways: trader_service has no row; the SDK resolves nothing; a buy by quantity, a sell by quantity and a buy
    by amount are each refused, and nothing reaches the order RPC; IB is asked for the text as typed, on the
    exchange and in the currency typed, and for nothing else; and the catalogue is asked for the text as typed
    and for nothing else - not for the text with a second word after it. `buy BRK --exchange NYSE` beside a
    stored `BRK B` is not an order for the class B share. The stored ticker, typed whole, is still itself."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**held), definition(**AMD)]))
    whole, beside = held['symbol'], f'beside a stored {held["symbol"]}'
    ways = [{'exchange': venue} for venue in venues_of(held)] + hints_of(held)[1:]
    assert len(ways) == 4
    for hints in ways:
        service = Service(accessor, ib=listings(held, AMD))
        sdk = sdk_for(service)
        assert sdk.resolve(whole) == [definition(**held)] and service.ib_requests == []     # ... and remembered
        exchange, currency = hints.get('exchange', ''), hints.get('currency', '')
        served = service.resolve_symbol(typed, exchange=exchange, sec_type='STK')
        assert served == [], (
            f'trader_service answered {typed} {hints} {beside} with {[(row.conId, row.symbol) for row in served]}')
        resolved = sdk.resolve(typed, **hints)
        assert resolved == [], (
            f'the SDK resolved {typed} {hints} {beside} to {[(row.conId, row.symbol) for row in resolved]}')
        for order in (lambda: sdk.buy(typed, quantity=140, market=True, **hints),
                      lambda: sdk.sell(typed, quantity=140, market=True, **hints),
                      lambda: sdk.buy(typed, amount=5250.0, limit_price=41.37, **hints)):
            refusal = refused(order)
            assert service.orders == [], (
                f'an order typed as {typed} {hints} {beside} went out for conId {service.sent_conids()}')
            assert refusal == f'Could not resolve symbol: {typed}'
        assert set(service.asked_of_ib()) == {(typed, 'STK', exchange, currency)}, (
            f'{typed} {hints} {beside}: IB was asked {service.asked_of_ib()}')
        sdk.sell(whole, quantity=25, market=True)
        assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
            (held['con_id'], whole)]
        assert set(service.asked_of_ib()) == {(typed, 'STK', exchange, currency)}   # ... that one from the catalogue
        assert set(service.local_questions) == {(whole, '', '', 'STK'), (typed, exchange, '', 'STK')}, (
            f'{typed} {hints} {beside}: the catalogue was asked {sorted(set(service.local_questions))} - not only '
            f'for the two texts typed')


@pytest.mark.parametrize('held,typed', NEAR_ON_ITS_EXCHANGE, ids=NEAR_ON_ITS_EXCHANGE_IDS)
def test_the_contract_of_a_held_position_is_not_used_for_a_text_near_its_ticker_typed_on_its_exchange(db, held,
                                                                                                    typed):
    """The SDK's memory of the positions it has shown, asked WITH what is the held position's own. 140 shares
    of a class share, a preferred share or a ticker with a mark in it are held on the listing exchange and
    remembered, by ``portfolio()``. The catalogue is empty and IB lists the holding and AMD. A text that is
    only near the held ticker - its first word, the text before its mark, all but its last character - is
    typed on the exchange the position is held on, on that exchange in the position's currency, and in that
    currency alone: each a hint the remembered contract satisfies.

    Each way, `buy TEXT` is refused and nothing reaches the order RPC: `buy BRK --exchange NYSE` beside a held
    `BRK B` is not an order for the class B share, traded from the remembered contract. Nor is a stop placed
    for the text on the held position (``place_protective_order``): it is not sent, and the answer says it
    never was. IB is asked for the text as typed, on the exchange and in the currency typed, and for nothing
    else. The held ticker, typed whole on its exchange and in its currency, is traded from the remembered
    contract, and neither the catalogue nor IB is asked about it."""
    service, sdk = holding_sdk(accessor_for(db), held, ib=listings(held, AMD))
    beside = f'beside a held {held["symbol"]}'
    for hints in hints_of(held):
        already = len(service.ib_requests)
        refusal = refused(lambda: sdk.buy(typed, quantity=140, market=True, **hints))
        assert service.orders == [], (f'`buy {typed}` {hints} {beside} was traded from the remembered contract: an '
                                      f'order for conId {service.sent_conids()}')
        assert refusal == f'Could not resolve symbol: {typed}'
        stop = sdk.place_protective_order(typed, 'SELL', quantity=140, order_type='STP', aux_price=37.25, **hints)
        assert service.orders == [], (f'a stop typed for {typed} {hints} {beside} was placed on the remembered '
                                      f'contract: conId {service.sent_conids()}')
        assert not stop.is_success() and stop.not_submitted and f'Could not resolve symbol {typed}' in stop.error
        assert set(service.asked_of_ib()[already:]) == {
            (typed, 'STK', hints.get('exchange', ''), hints.get('currency', ''))}, (
            f'{typed} {hints} {beside}: IB was asked {service.asked_of_ib()[already:]}')
    assert set(service.local_questions) == {
        (typed, hints.get('exchange', ''), '', 'STK') for hints in hints_of(held)}, (
        f'{typed} {beside}: the catalogue was asked {sorted(set(service.local_questions))} - not only for the text '
        f'typed')
    asked_the_catalogue, asked_ib = len(service.local_questions), len(service.ib_requests)
    sdk.sell(held['symbol'], quantity=25, market=True, exchange=held['primary'], currency=held['currency'])
    whole = sdk.place_protective_order(held['symbol'], 'SELL', quantity=25, order_type='STP', aux_price=37.25,
                                       exchange=held['primary'])
    assert whole.is_success()
    assert [(order['contract'].conId, order['contract'].symbol, order['quantity']) for order in service.orders] == [
        (held['con_id'], held['symbol'], 25)] * 2
    assert (len(service.local_questions), len(service.ib_requests)) == (asked_the_catalogue, asked_ib), (
        'the held ticker was resolved again instead of traded from its remembered contract')


@pytest.mark.parametrize('held,typed', [(BRK_B, 'BRK'), (SCHW_PRD, 'SCHW PR'), (MARKED['BF-B'], 'BF')],
                         ids=['BRK beside a held BRK B', 'SCHW PR beside a held SCHW PRD', 'BF beside a held BF-B'])
def test_a_dispatched_order_for_a_text_near_a_held_ticker_on_its_exchange_is_not_traded_from_the_held_position(
        db, capsys, monkeypatch, held, typed):
    """Through the real parser and dispatch, after ``portfolio()`` has shown the holding. 140 shares of
    `BRK B` - or of `SCHW PRD`, or of `BF-B` - are held on NYSE, and IB lists no ticker that is its first word,
    seven of its eight characters or the text before its hyphen. `buy TEXT --market --quantity 140 --exchange
    NYSE`, `sell TEXT --limit 41.37 --quantity 140 --exchange NYSE` and `protect TEXT --stop 64.5 --quantity 140
    --exchange NYSE --force` send nothing: each says it could not resolve the text, and none is traded from
    the remembered contract of the held position, which the answer never shows. `protect TEXT --stop 64.5
    --exchange NYSE` and `protect TEXT --stop 64.5 --currency USD`, which take their quantity from the holding
    the text names, find no open position. The same three commands for the held ticker, typed whole, go out on
    the held contract."""
    catalogue_config(monkeypatch, db)
    service, sdk = holding_sdk(accessor_for(db), held, ib=listings(held, AMD))
    exchange, whole = held['primary'], held['symbol']
    for argv in (('buy', typed, '--market', '--quantity', '140', '--exchange', exchange),
                 ('sell', typed, '--limit', '41.37', '--quantity', '140', '--exchange', exchange),
                 ('protect', typed, '--stop', '64.5', '--quantity', '140', '--exchange', exchange, '--force')):
        out = run_cli(sdk, capsys, *argv)
        assert service.orders == [], (f'`{" ".join(argv)}` beside a held {whole} was traded from the remembered '
                                      f'contract: conId {service.sent_conids()}')
        assert f'Could not resolve symbol: {typed}' in out and whole not in out and str(held['con_id']) not in out, out
    for hint in (('--exchange', exchange), ('--currency', held['currency'])):
        out = run_cli(sdk, capsys, 'protect', typed, '--stop', '64.5', *hint)
        assert service.orders == [], (f'`protect {typed} --stop 64.5 {" ".join(hint)}` beside a held {whole} '
                                      f'placed a stop on conId {service.sent_conids()}')
        assert f'{typed}: no open position found' in out, out
    assert set(service.asked_of_ib()) == {(typed, 'STK', exchange, '')}
    for argv in (('buy', whole, '--market', '--quantity', '25', '--exchange', exchange),
                 ('sell', whole, '--limit', '41.37', '--quantity', '25', '--exchange', exchange),
                 ('protect', whole, '--stop', '64.5', '--quantity', '25', '--exchange', exchange)):
        run_cli(sdk, capsys, *argv)
    assert [(order['contract'].conId, order['contract'].symbol, order['quantity']) for order in service.orders] == [
        (held['con_id'], whole, 25)] * 3
    assert set(service.asked_of_ib()) == {(typed, 'STK', exchange, '')}, service.asked_of_ib()
    assert service.local_questions == [(typed, exchange, '', 'STK')] * 3, (
        f'the catalogue was asked {service.local_questions}: only the text as typed, once for each of the three '
        f'commands that reached the SDK with it, and nothing for the held ticker')


def test_no_part_of_a_held_ticker_is_traded_from_its_remembered_contract_on_the_exchange_it_is_held_on(db):
    """The sweep of the SDK's memory of held positions once more, with what is the holding's own typed beside
    each part. For EVERY ticker of the near pool, every marked ticker, every ticker of the long pool and every
    dotted ticker, named or constructed - held on NYSE in USD and remembered, alone, with the catalogue empty
    and IB listing nothing - every proper part of it (of a long ticker every beginning and every end; of a
    named dotted one every part without a dot; of a constructed dotted one the text before its first dot, one
    character to fifteen) is typed three ways: on NYSE, on NYSE in USD, and in USD alone - each a hint the
    remembered contract satisfies. Each way `buy PART` is refused and nothing reaches the order RPC. And where
    the part is the first word of the held ticker or the text before its mark, a stop for it on NYSE
    (``place_protective_order``, which reads the same memory) is not sent, and the answer says it never was.

    No part of a held ticker - its first word, the text before its dot or any other mark, fifteen of its
    sixteen characters - is traded from the remembered contract because the exchange it is held on, or its
    currency, was typed with it. IB is asked for the part as typed, on the exchange and in the currency typed,
    and the catalogue for the part on the exchange typed - and neither for anything else. The whole ticker,
    typed last on NYSE in USD, is traded from the remembered contract, and neither is asked about it. Nothing
    is drawn."""
    accessor = accessor_for(db)
    accessor.library = MemoryStore({})
    named_dotted = [spec['symbol'] for spec in (*DOTTED, *LONGER_DOTTED)]
    held_tickers = list(NEAR_TICKERS) + list(MARKED_TICKERS) + list(LONG_TICKERS) + named_dotted + list(DOTTED_TICKERS)
    ways = ({'exchange': 'NYSE'}, {'exchange': 'NYSE', 'currency': 'USD'}, {'currency': 'USD'})
    asked, before_a_dot = collections.Counter(), set()
    with quiet_logs():                                             # the service logs every question it is put
        for index, ticker in enumerate(held_tickers):
            service = ProtectingService(accessor)                  # an IB that lists nothing
            sdk = sdk_for(service)
            holding = Contract(conId=61000007 + 104729 * index, symbol=ticker, secType='STK', exchange='NYSE',
                               currency='USD')
            sdk._contract_map[ticker] = sdk._to_contract(holding)   # what portfolio() keeps for the row
            parts = (proper_prefixes(ticker) + proper_suffixes(ticker) if ticker in LONG_TICKERS
                     else [before_the_dot(ticker)] if ticker in DOTTED_TICKERS
                     else [part for part in near_parts(ticker) if '.' not in part])
            for part in parts:
                beside = f'beside a held {ticker!r}'
                for hints in ways:
                    refusal = refused(lambda: sdk.buy(part, quantity=140, market=True, **hints))
                    assert service.orders == [], (f'`buy {part}` {hints} {beside} was traded from the remembered '
                                                  f'contract: an order for conId {service.sent_conids()}')
                    assert refusal == f'Could not resolve symbol: {part}'
                before_a_mark = part in (first_word(ticker), before_the_dot(ticker)) or (
                    ticker in MARKED_TICKERS and part == 'BF')
                if before_a_mark:
                    stop = sdk.place_protective_order(part, 'SELL', quantity=140, order_type='STP', aux_price=37.25,
                                                      exchange='NYSE')
                    assert service.orders == [], (f'a stop for {part!r} on NYSE {beside} was placed on the remembered '
                                                  f'contract: conId {service.sent_conids()}')
                    assert not stop.is_success() and stop.not_submitted
                    assert f'Could not resolve symbol {part}' in stop.error
                asked['a part'] += 1
                asked['seven or more characters it starts with'] += part in proper_prefixes(ticker, at_least=7)
                asked['a first word, or the text before a mark'] += before_a_mark
            assert set(service.asked_of_ib()) == {
                (part, 'STK', hints.get('exchange', ''), hints.get('currency', '')) for part in parts for hints in ways}
            assert set(service.local_questions) == {
                (part, hints.get('exchange', ''), '', 'STK') for part in parts for hints in ways}, (
                f'beside a held {ticker!r} the catalogue was asked for more than the parts typed')
            asked_the_catalogue, asked_ib = len(service.local_questions), len(service.ib_requests)
            sdk.sell(ticker, quantity=25, market=True, exchange='NYSE', currency='USD')
            assert [(order['contract'].conId, order['contract'].symbol) for order in service.orders] == [
                (holding.conId, ticker)]
            assert (len(service.local_questions), len(service.ib_requests)) == (asked_the_catalogue, asked_ib), (
                f'the held {ticker!r} was resolved again')
            before_a_dot.add(len(before_the_dot(ticker)) if ticker in DOTTED_TICKERS else 0)
    assert (asked['a part'], asked['seven or more characters it starts with']) == (579, 78), asked
    assert asked['a first word, or the text before a mark'] == (
        3 + len(MARKED_TICKERS) + 6 + len(named_dotted) + len(DOTTED_TICKERS)), asked
    assert before_a_dot == set(range(0, 16)), sorted(before_a_dot)                 # one character ... fifteen


def test_for_all_tickers_of_up_to_sixteen_characters_no_proper_part_names_the_row(db):
    """For ALL texts of sixteen characters written as IB writes a ticker (``sixteen_characters``:
    upper-case letters and digits in one to four words) and EVERY ticker such a text gives when
    it is cut short, each stored alone beside a bystander: the whole ticker finds its row, and
    EVERY proper part of it finds no row in the catalogue - bare, and as a stock on the row's
    exchange within its universe - and nothing in ``Universe.find_symbol``. (A part that
    happens to be the bystander's whole ticker finds the bystander, and only it.)

    How long a generated ticker is, is not a draw: every example stores the text written as
    ONE word (its spaces filled in) cut to every length from two characters to sixteen, and the
    text itself, in its words, cut wherever a cut does not end in a space. So every example
    asks for one of two characters, for seven of eight and for fifteen of sixteen. The test
    counts the tickers it stored by their length and fails unless each length from two to
    sixteen was stored once per example at least. The store is in memory, as in the properties
    above; the accessor is production's."""
    accessor = accessor_for(db)
    bystander = definition(**POOL_BYSTANDER)
    examples, stored_lengths = 25, collections.Counter()

    @settings(max_examples=examples, deadline=None)
    @given(text=sixteen_characters())
    def check(text):
        assert len(text) == MAX_TICKER and text == text.strip() and '  ' not in text
        tickers = dict.fromkeys(cuts(text.replace(' ', '0'), at_least=2) + cuts(text, at_least=2))
        for ticker in tickers:
            row = definition(418893644 + len(ticker), ticker, 'SMART', 'NYSE', 'USD', valid='SMART,NYSE')
            rows = [bystander, row]
            accessor.library = MemoryStore({'watch': rows})
            accessor.invalidate_resolver_cache()
            universe = Universe('watch', rows)
            for question in [ticker] + near_parts(ticker) + [ticker]:       # whole first: answered and remembered
                named = [found for found in rows if found.symbol == question]
                what = (f'{question!r}, {len(question)} of the {len(ticker)} characters of the stored {ticker!r}'
                        if question != ticker else f'{ticker!r} whole')
                for hints in ({}, {'exchange': 'NYSE', 'sec_type': 'STK', 'universe': 'watch'}):
                    answer = accessor.resolve_symbol(question, **hints)
                    expected = [found for found in named if asked_for(found, question, hints.get('exchange', ''))]
                    assert answer == expected, (
                        f'{what} {hints}: answered with {[(found.conId, found.symbol) for found in answer]}')
                found = universe.find_symbol(question)
                assert found == (named[0] if named else None), (
                    f'{what}: found {found and (found.conId, found.symbol)}')
                assert row in named if question == ticker else row not in named
            if ' ' not in ticker:
                stored_lengths[len(ticker)] += 1
            event(f'a ticker of {ticker.count(" ") + 1} word(s)')

    check()
    for size in range(2, MAX_TICKER + 1):
        assert stored_lengths[size] >= examples, f'a one-word ticker of {size} characters: {stored_lengths}'


# ---------------------------------------------------------------------------
# The accessor: writers
# ---------------------------------------------------------------------------

def test_insert_appends_one_row_and_a_new_process_reads_it(db):
    accessor = accessor_for(db)
    accessor.insert('watch', definition(**BHP_ASX))
    accessor.insert('watch', definition(**BHP_ADR))
    accessor.insert('other', definition(**AMD))
    assert stored(db, 'watch') == [definition(**BHP_ASX), definition(**BHP_ADR)]
    assert stored(db, 'other') == [definition(**AMD)]


def test_update_replaces_exactly_the_named_universe(db):
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BHP_ASX), definition(**AMD)]))
    accessor.update(Universe('other', [definition(**STM_PARIS)]))
    accessor.update(Universe('watch', [definition(**BHP_ADR)]))
    assert stored(db, 'watch') == [definition(**BHP_ADR)]
    assert stored(db, 'other') == [definition(**STM_PARIS)]


def test_delete_removes_exactly_the_named_universe(db):
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BHP_ASX)]))
    accessor.update(Universe('other', [definition(**AMD)]))
    accessor.delete('watch')
    assert accessor_for(db).list_universes() == ['other']
    assert stored(db, 'watch') == [] and stored(db, 'other') == [definition(**AMD)]
    accessor.delete('never_written')                               # nothing to delete is not an error
    assert accessor_for(db).list_universes() == ['other']


@pytest.mark.parametrize('writer', ['update', 'insert', 'delete', 'import'])
def test_a_write_through_an_accessor_is_seen_by_its_next_answer(db, writer):
    """The accessor remembers answers; its OWN write must make it forget them, whichever
    writer it was - or a running service would keep trading the row it just replaced."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BHP_ADR)]))
    assert accessor.resolve_symbol('BHP') == [definition(**BHP_ADR)]         # now remembered
    assert accessor.resolve_symbol(4721) == [definition(**BHP_ADR)]
    if writer == 'update':
        accessor.update(Universe('watch', [definition(**BHP_ASX)]))
        expected = [definition(**BHP_ASX)]
    elif writer == 'insert':
        accessor.insert('watch', definition(**BHP_ASX))
        expected = [definition(**BHP_ADR), definition(**BHP_ASX)]
    elif writer == 'delete':
        accessor.delete('watch')
        expected = []
    else:
        accessor.update_from_csv_str('watch', 'symbol,conId,secType,exchange,currency\nBHP,4036812,STK,ASX,AUD\n')
        expected = accessor_for(db).resolve_symbol('BHP')
        assert len(expected) == 2
    assert accessor.resolve_symbol('BHP') == expected


def test_today_a_csv_import_stores_a_row_for_every_line_and_leaves_missing_columns_blank(db):
    """TODAY, pinned by name (BUG-91; the statements it violates - an imported row has an
    integer conId and an identity - are xfail(strict) in tests/test_universe_cli_handlers.py):
    every line of the file becomes a stored row and is counted, whatever it lacks; a column
    the file does not have is stored blank - here the conId, the security type and the listing
    venue - and the rows the universe already held stay ahead of the imported ones."""
    accessor = accessor_for(db)
    accessor.update(Universe('imported', [definition(**AMD)]))
    count = accessor.update_from_csv_str(
        'imported', 'symbol,exchange,currency,longName\nBHP,ASX,AUD,BHP GROUP\nSTM,SBF,EUR,STMICRO\n')
    assert count == 2
    kept, bhp, stm = stored(db, 'imported')
    assert kept == definition(**AMD)
    assert (bhp.symbol, bhp.exchange, bhp.currency, bhp.longName, bhp.primaryExchange, bhp.secType) == (
        'BHP', 'ASX', 'AUD', 'BHP GROUP', '', '')
    assert (stm.symbol, stm.exchange, stm.currency, stm.longName) == ('STM', 'SBF', 'EUR', 'STMICRO')
    assert accessor.update_from_csv_str('imported', 'symbol,exchange\n') == 0
    assert len(stored(db, 'imported')) == 3


def test_today_the_running_service_answers_a_conid_from_the_row_it_remembers(db):
    """TODAY, pinned by name (BUG-96; whether a remembered answer is checked against the store
    is owner decision 19 - the statement this violates is xfail(strict) in tests/invariants/
    test_catalogue_resolution_machine.py, and tests/test_universe_cache_misses.py pins the same
    memory at the accessor). AIG is stored with its home-listing row and the running service
    has answered its conId from it. An operator replaces the row with the SMART-routed one,
    then removes it, through `mmr universe ...` - another process. The running service goes on
    answering the conId with the row it remembers - an order by conId keeps the old route -
    while a process started now answers with what the store holds. The service's own next
    write of any universe (a new position, the wipe at start) ends it."""
    service = Service(accessor_for(db))
    sdk = sdk_for(service)
    operator = accessor_for(db)
    operator.update(Universe('watch', [definition(**AMD)]))
    operator.update(Universe('downloads', [definition(**AIG_HOME)]))
    assert sdk.resolve(4391) == [definition(**AMD)]                           # not the only answer it remembers
    assert sdk.resolve(61319701) == [definition(**AIG_HOME)]                  # answered, and remembered
    assert sdk._resolve_contract(61319701).exchange == 'NYSE'

    def started_now():
        return sdk_for(Service(accessor_for(db)))

    operator.update(Universe('downloads', [definition(**AIG_SMART)]))         # the correction
    assert started_now().resolve(61319701) == [definition(**AIG_SMART)]
    assert started_now()._resolve_contract(61319701).exchange == 'SMART'
    assert sdk.resolve(61319701) == [definition(**AIG_HOME)]                  # TODAY: the row it remembers
    assert sdk._resolve_contract(61319701).exchange == 'NYSE'

    operator.update(Universe('downloads', []))                                # ... and the removal
    assert started_now().resolve(61319701) == []
    assert sdk.resolve(61319701) == [definition(**AIG_HOME)]                  # TODAY: a row the store no longer holds

    operator.update(Universe('downloads', [definition(**AIG_SMART)]))
    Trader.clear_portfolio_universe(service.trader)                           # the service's own write
    assert sdk.resolve(61319701) == [definition(**AIG_SMART)]
    assert sdk._resolve_contract(61319701).exchange == 'SMART'


def test_today_the_running_service_answers_a_ticker_on_its_exchange_from_the_row_it_remembers(db):
    """TODAY, pinned by name (BUG-96 for the third way a command names an instrument, beside
    the conId above; owner decision 19). What is remembered is the answer to ONE question:

      - a question never asked is answered from the store, whatever the service remembers for
        another: the bare ticker `STM` has been answered (the Milan listing, the one row there
        was); an operator stores the Paris line, and `STM` on SBF finds it at once, without IB;
      - and from then on THAT answer is remembered: the operator re-points the row to the
        second line of the share - same ticker, same venue, same currency, another conId - and
        `buy STM --exchange SBF` on the running service is still an order for the old line,
        while a process started now sends the new one; the operator removes the row, and the
        running service still answers with it, never asking IB, where a process started now
        asks IB and is told there are two lines.

    The service's own next write of any universe ends it."""
    service = Service(accessor_for(db), ib=listings(STM_PARIS, STM_PARIS_LINE_2, STM_MILAN))
    sdk = sdk_for(service)
    operator = accessor_for(db)
    operator.update(Universe('watch', [definition(**STM_MILAN)]))
    assert service.resolve_symbol('STM', sec_type='STK') == [definition(**STM_MILAN)]   # answered, and remembered

    def started_now():
        return sdk_for(Service(accessor_for(db), ib=listings(STM_PARIS, STM_PARIS_LINE_2, STM_MILAN)))

    operator.insert('watch', definition(**STM_PARIS))
    assert sdk.resolve('STM', exchange='SBF') == [definition(**STM_PARIS)]    # never asked: from the store
    assert sdk._resolve_contract('STM', exchange='SBF').conId == 1001
    assert service.ib_requests == []

    operator.update(Universe('watch', [definition(**STM_MILAN), definition(**STM_PARIS_LINE_2)]))   # re-pointed
    assert started_now()._resolve_contract('STM', exchange='SBF').conId == 1003
    assert sdk._resolve_contract('STM', exchange='SBF').conId == 1001         # TODAY: the row it remembers
    sdk.buy('STM', quantity=25, market=True, exchange='SBF')
    assert service.sent_conids() == [1001]                                    # ... and that is what goes out

    operator.update(Universe('watch', [definition(**STM_MILAN)]))             # ... and the removal
    with pytest.raises(ValueError, match='Ambiguous contract'):
        started_now()._resolve_contract('STM', exchange='SBF')
    assert sdk.resolve('STM', exchange='SBF') == [definition(**STM_PARIS)]    # TODAY: a row the store no longer holds
    assert sdk._resolve_contract('STM', exchange='SBF').conId == 1001
    assert service.ib_requests == []                                          # IB was never asked

    Trader.clear_portfolio_universe(service.trader)                           # the service's own write
    assert sdk.resolve('STM', exchange='SBF') == started_now().resolve('STM', exchange='SBF')
    with pytest.raises(ValueError, match='Ambiguous contract'):
        sdk._resolve_contract('STM', exchange='SBF')


@pytest.mark.parametrize('path,looks_like_a_path', [
    ('/var/data/mmr.duckdb', True),
    ('/var/data/catalogue', True),            # absolute, whatever the suffix
    ('~/mmr/data/mmr.duckdb', True),
    ('~/mmr/data/catalogue', True),
    ('data/mmr.duckdb', True),                # relative, by its suffix
    ('mmr.duckdb', True),
    ('localhost', False),                     # the host name of the store this replaced
    ('data/mmr.db', False),
    ('', False),
])
def test_today_which_database_file_the_accessor_opens(monkeypatch, path, looks_like_a_path):
    """TODAY, pinned by name: a `duckdb_path` that is absolute, starts with `~` or ends in
    `.duckdb` is opened as given; ANYTHING ELSE silently selects the default database
    (a mistyped path reads another catalogue - reader's D55; no refusal exists)."""
    opened = []
    monkeypatch.setattr(universe_module, 'DuckDBObjectStore', lambda db_path: opened.append(db_path) or object())
    monkeypatch.setattr(universe_module, '_default_db_path', lambda: '<the default database>')
    accessor = UniverseAccessor(path, 'Universes')
    assert opened == [path if looks_like_a_path else '<the default database>']
    assert (accessor.duckdb_path, accessor.universe_library) == (path, 'Universes')


# ---------------------------------------------------------------------------
# Writers outside the accessor: the trader's portfolio universe
# ---------------------------------------------------------------------------

def _bare_trader(db) -> Trader:
    trader = object.__new__(Trader)
    trader.universe_accessor = accessor_for(db)
    trader._known_portfolio_conids = set()
    return trader


def _holding(con_id, symbol, exchange, currency) -> PortfolioItem:
    return PortfolioItem(contract=Contract(conId=con_id, symbol=symbol, secType='STK', exchange=exchange,
                                           currency=currency),
                         position=140.0, marketPrice=71.25, marketValue=9975.0, averageCost=69.8,
                         unrealizedPNL=203.0, realizedPNL=0.0, account='DU1234567')


def test_a_new_holding_is_stored_from_the_first_details_row_ib_gives_for_its_conid(db):
    """IB answers the conId question with the SMART row first and the direct row second: the
    row stored in `portfolio` is the first, it carries the holding's conId, and it is stored
    once however often the position is reported."""
    asked = []

    async def contract_details(contract):
        asked.append(contract)
        return [details(**AIG_SMART), details(**AIG_HOME)]

    trader = _bare_trader(db)
    trader.client = SimpleNamespace(get_contract_details_async=contract_details)
    accessor_for(db).update(Universe('portfolio', [definition(**AMD)]))
    for _ in range(3):
        asyncio.run(trader.update_portfolio_universe(_holding(61319701, 'AIG', 'NYSE', 'USD')))
    assert stored(db, 'portfolio') == [definition(**AMD), definition(**AIG_SMART)]
    assert [(c.conId, c.symbol, c.exchange) for c in asked] == [(61319701, '', '')]   # by conId alone, once
    # and from then on the running trader resolves the holding by ticker and by conId
    assert trader.universe_accessor.resolve_symbol('AIG') == [definition(**AIG_SMART)]
    assert trader.universe_accessor.resolve_symbol(61319701) == [definition(**AIG_SMART)]


@pytest.mark.parametrize('answer', ['nothing', 'failure'])
def test_a_holding_ib_cannot_describe_is_left_out_of_the_catalogue(db, answer):
    """No details, or a failed lookup: nothing is stored for the holding (and nothing else is
    lost); the next report of the position asks again."""
    calls = []

    async def contract_details(contract):
        calls.append(contract.conId)
        if answer == 'failure':
            raise TimeoutError('contract details timed out')
        return []

    trader = _bare_trader(db)
    trader.client = SimpleNamespace(get_contract_details_async=contract_details)
    accessor_for(db).update(Universe('portfolio', [definition(**AMD)]))
    asyncio.run(trader.update_portfolio_universe(_holding(61319701, 'AIG', 'NYSE', 'USD')))
    asyncio.run(trader.update_portfolio_universe(_holding(61319701, 'AIG', 'NYSE', 'USD')))
    assert stored(db, 'portfolio') == [definition(**AMD)]
    assert calls == [61319701, 61319701]


def test_the_wipe_empties_the_portfolio_universe_and_nothing_else(db):
    trader = _bare_trader(db)
    trader.universe_accessor.update(Universe('portfolio', [definition(**BHP_ASX), definition(**AMD)]))
    trader.universe_accessor.update(Universe('watch', [definition(**BHP_ADR)]))
    assert trader.universe_accessor.resolve_symbol('BHP') == [definition(**BHP_ASX), definition(**BHP_ADR)]
    Trader.clear_portfolio_universe(trader)
    assert stored(db, 'portfolio') == []
    assert stored(db, 'watch') == [definition(**BHP_ADR)]
    assert accessor_for(db).list_universes() == ['portfolio', 'watch']       # emptied, not deleted
    # the trader's own next answer no longer includes the wiped row
    assert trader.universe_accessor.resolve_symbol('BHP') == [definition(**BHP_ADR)]
    assert trader.universe_accessor.resolve_symbol(4036812) == []


def test_a_trader_start_empties_the_portfolio_universe_before_it_reaches_the_gateway(db, tmp_path, monkeypatch):
    """The real ``Trader.connect()`` body with the gateway refusing the connection: by then the
    catalogue it opened is the configured one and `portfolio` is empty - yesterday's holdings
    do not answer a ticker today - while every other universe is untouched."""
    accessor_for(db).update(Universe('portfolio', [definition(**BHP_ASX), definition(**AMD)]))
    accessor_for(db).update(Universe('watch', [definition(**BHP_ADR)]))
    reached = []

    class GatewayDown:
        def __init__(self, **kwargs):
            self.ib = SimpleNamespace(connectedEvent=Event('connectedEvent'),
                                      disconnectedEvent=Event('disconnectedEvent'))

        def connect(self):
            reached.append(stored_ids(db, 'portfolio'))
            raise ConnectionRefusedError('gateway is not up')

    monkeypatch.setattr(trading_runtime, 'IBAIORx', GatewayDown)
    trader = object.__new__(Trader)
    trader.ib_server_address, trader.ib_server_port = '127.0.0.1', 1
    trader.trading_runtime_ib_client_id, trader.ib_account = 905, 'DU1234567'
    trader.history_duckdb_path = str(tmp_path / 'history.duckdb')
    trader.duckdb_path, trader.universe_library = db, LIBRARY
    # What __init__ leaves when gateway recovery is switched off (gateway_lost_after_s: 0): connect()
    # reads both and then builds no statement writer. This Trader never went through __init__.
    trader._gateway_watch = trader._gateway_marker = None
    with pytest.raises(ConnectionRefusedError):
        Trader.connect.__wrapped__(trader)                         # the body, without the retry decorator
    assert reached == [[]], 'the portfolio universe still held rows when the gateway was contacted'
    assert stored(db, 'portfolio') == []
    assert stored(db, 'watch') == [definition(**BHP_ADR)]
    assert (trader.universe_accessor.duckdb_path, trader.universe_accessor.universe_library) == (db, LIBRARY)


# ---------------------------------------------------------------------------
# Writers outside the accessor: the deploy-time registration
# ---------------------------------------------------------------------------

STRATEGY_SOURCE = '''
from trader.trading.strategy import Strategy


class Quiet(Strategy):
    def on_prices(self, prices):
        return None
'''


def _deploy(db, tmp_path, monkeypatch, capsys, ib, conid):
    """`mmr strategies deploy quiet --conids N` with the real handler; the short-lived SDK it
    builds is a real MMR over the scripted service."""
    import trader.sdk
    catalogue_config(monkeypatch, db, strategy_config_file=str(tmp_path / 'strategy_runtime.yaml'),
                     zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=1)
    service = Service(accessor_for(db), ib=ib)

    def connected(*args, **kwargs):
        sdk = sdk_for(service)
        sdk.connect = lambda *a, **k: sdk
        sdk.close = lambda: None
        return sdk

    monkeypatch.setattr(trader.sdk, 'MMR', connected)
    module = tmp_path / 'quiet.py'
    module.write_text(STRATEGY_SOURCE)
    run_cli(sdk_for(service), capsys, 'strategies', 'deploy', 'quiet', '--conids', str(conid),
            '--module', str(module), '--class', 'Quiet')
    return service


def test_deploy_registers_an_unknown_conid_in_downloads_from_ibs_answer(db, tmp_path, monkeypatch, capsys):
    service = _deploy(db, tmp_path, monkeypatch, capsys, listings(AAPL, AMD), 265598)
    assert stored(db, 'downloads') == [definition(**AAPL)]
    assert [c.conId for c in service.ib_requests] == [265598]


def test_deploy_does_not_register_a_conid_some_universe_already_holds(db, tmp_path, monkeypatch, capsys):
    accessor_for(db).update(Universe('watch', [definition(**AAPL)]))
    service = _deploy(db, tmp_path, monkeypatch, capsys, listings(AAPL), 265598)
    assert stored(db, 'downloads') == [] and service.ib_requests == []


def test_deploy_registers_an_instrument_that_only_the_portfolio_knows(db, tmp_path, monkeypatch, capsys):
    """`portfolio` is emptied at every start of trader_service: a strategy whose instrument stood
    there alone was RUNNING without a bar after the next restart (paper, 2026-12-22)."""
    accessor_for(db).update(Universe('portfolio', [definition(**AAPL)]))
    _deploy(db, tmp_path, monkeypatch, capsys, lambda contract: [details(**AAPL)], 265598)
    accessor_for(db).update(Universe('portfolio', []))
    assert [row.conId for row in stored(db, 'downloads')] == [265598]


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what a catalogue writer may store; BUG-70, handed back by '
                                       'fix unit U23) - the deploy-time registration appends resolved[0] to '
                                       '`downloads` without comparing its conId with the one deployed')
def test_deploy_registers_only_the_conid_it_was_given(db, tmp_path, monkeypatch, capsys):
    """Whatever IB answers the conId question with, a row of ANOTHER instrument is never
    registered for it - in `downloads` or in any other universe (sdk._resolve_contract makes
    this comparison; this writer does not)."""
    _deploy(db, tmp_path, monkeypatch, capsys, lambda contract: [details(**AAPL)], 111)
    registered = {name: [row.conId for row in stored(db, name)] for name in accessor_for(db).list_universes()}
    assert all(con_ids in ([], [111]) for con_ids in registered.values()), registered


# ---------------------------------------------------------------------------
# The currency pairs: one base currency, two rows
# ---------------------------------------------------------------------------

def test_two_pairs_with_one_base_currency_are_two_rows_told_apart_by_conid(db):
    """EUR.USD and EUR.GBP are both held: two rows under the one symbol `EUR`. Each answers its
    own conId, and the base currency with the quote currency stated is that pair."""
    accessor = accessor_for(db)
    accessor.update(Universe('portfolio', [definition(**EURUSD), definition(**EURGBP)]))
    sdk = sdk_for(Service(accessor, ib=idealpro))
    assert sdk.resolve(12087792, sec_type='CASH') == [definition(**EURUSD)]
    assert sdk.resolve(12087807, sec_type='CASH') == [definition(**EURGBP)]
    assert sdk._resolve_contract(12087807, sec_type='CASH').currency == 'GBP'
    assert sdk._resolve_contract(12087792, sec_type='CASH').currency == 'USD'
    assert sdk._resolve_contract('EUR', sec_type='CASH', currency='GBP').conId == 12087807
    assert sdk._resolve_contract('EUR', sec_type='CASH', currency='USD').conId == 12087792


def test_today_a_bare_base_currency_with_two_stored_pairs_is_refused_as_ambiguous(db):
    """TODAY, pinned by name (BUG-71, the same rule as the single stored pair above): with
    EUR.USD and EUR.GBP both held, the text `EUR` is refused naming both - the catalogue
    answers before the pair rule, so what `EUR` means depends on what is held. What a bare
    base currency SHOULD mean (the pair with USD, or a refusal) is the owner's."""
    accessor = accessor_for(db)
    accessor.update(Universe('portfolio', [definition(**EURUSD), definition(**EURGBP)]))
    service = Service(accessor, ib=idealpro)
    with pytest.raises(ValueError, match='Ambiguous contract') as refused:
        sdk_for(service)._resolve_contract('EUR', sec_type='CASH')
    assert '12087792' in str(refused.value) and '12087807' in str(refused.value)
    assert service.ib_requests == []


# ---------------------------------------------------------------------------
# Owner decision 19: nothing without an identity enters the catalogue
# ---------------------------------------------------------------------------

ROWS_WITHOUT_AN_IDENTITY = {
    'a text conId': definition('4391', 'AMD', 'SMART', 'NASDAQ', 'USD'),
    'conId 0': definition(0, 'AMD', 'SMART', 'NASDAQ', 'USD'),
    'conId -1': definition(-1, 'AMD', 'SMART', 'NASDAQ', 'USD'),
    'no symbol': definition(4391, '', 'SMART', 'NASDAQ', 'USD'),
    'no security type': definition(4391, 'AMD', 'SMART', 'NASDAQ', 'USD', sec_type=''),
    'no currency': definition(4391, 'AMD', 'SMART', 'NASDAQ', ''),
}


@pytest.mark.xfail(strict=True, reason='decision needed: 19 - UniverseAccessor.insert / update store whatever they are '
                                       'handed: a text, zero or negative conId, a blank symbol, security type or '
                                       'currency (three existing tests require the text-conId shape to be storable)')
@pytest.mark.parametrize('writer', ['insert', 'update'])
@pytest.mark.parametrize('flaw', sorted(ROWS_WITHOUT_AN_IDENTITY))
def test_a_row_without_an_identity_never_enters_the_catalogue(db, flaw, writer):
    """The assessment's property 3, stated for the two writers every other writer goes
    through: a row whose conId is not a positive int, or that names no symbol, security type or
    currency, is refused at the write - the universe holds afterwards exactly what it held."""
    accessor = accessor_for(db)
    accessor.update(Universe('watch', [definition(**BHP_ASX)]))
    row = ROWS_WITHOUT_AN_IDENTITY[flaw]
    try:
        if writer == 'insert':
            accessor.insert('watch', row)
        else:
            accessor.update(Universe('watch', [definition(**BHP_ASX), row]))
    except ValueError:
        pass
    assert stored(db, 'watch') == [definition(**BHP_ASX)], f'{flaw}: the row was stored'
