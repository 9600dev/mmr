"""A stored catalogue row and the instrument it stands for.

The catalogue (the universes in DuckDB) is the table every symbol and conId is
read from: `buy BHP`, `approve` of a pinned conId, the strategy runtime's
subscriptions. This file follows a row from the writer that stores it to the
contract an order is built from, one security type at a time (G100), and pins
the accessor's own identity decisions - int vs text, the exchange and type
filters, `TICKER.EXCHANGE`, one row per identical definition, the type ranking -
which at a46ee8a no mutation run measured.

Stack: the real SDK, the real service methods and a real UniverseAccessor on a
temp DuckDB file; IB is scripted (``catalogue_harness``). The writers exercised
are production's: the trader's portfolio writer and its wipe at start-up,
``UniverseAccessor.insert / update / delete / update_from_csv_str``, and the
deploy-time registration.

``xfail(strict)`` tests assert the CORRECT behaviour and name the defect.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from eventkit import Event
from ib_async import Contract, PortfolioItem

import trader.trading.trading_runtime as trading_runtime
from catalogue_harness import (
    AAPL_PUT, AMD, BHP_ADR, BHP_ASX, ES_DEC, EURGBP, EURUSD, LIBRARY, STM_MILAN, STM_PARIS, STM_PARIS_LINE_2,
    TOKYO_4391, Service, catalogue_config, definition, details, idealpro, listings, run_cli, sdk_for, stored,
    stored_ids,
)
from trader.data import universe as universe_module
from trader.data.data_access import SecurityDefinition
from trader.data.universe import Universe, UniverseAccessor
from trader.trading.trading_runtime import Trader

AIG_SMART = dict(con_id=61319701, symbol='AIG', exchange='SMART', primary='NYSE', currency='USD',
                 valid='SMART,NYSE')
AIG_HOME = dict(con_id=61319701, symbol='AIG', exchange='NYSE', primary='NYSE', currency='USD',
                valid='SMART,NYSE')
AAPL = dict(con_id=265598, symbol='AAPL', exchange='SMART', primary='NASDAQ', currency='USD',
            valid='SMART,NASDAQ')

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


@pytest.mark.xfail(strict=True, reason='BUG-70: the deploy-time registration appends resolved[0] to `downloads` '
                                       'without comparing its conId with the one deployed')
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
