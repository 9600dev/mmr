"""`mmr universe ...`: every branch of the handler that writes the instrument catalogue.

Why this file exists (G100): the catalogue decides what a bare symbol trades -
`buy BHP` is answered by whichever BHP row is stored - and at a46ee8a no test
executed the handler that stores those rows (0 of 73 statements). A handler
that raised on entry, stored the last listing instead of the first, dropped
the hints or wrote into `portfolio` instead of the named universe passed every
test.

Two kinds of test, on purpose:

* the handler's OWN decisions (what it asks ``resolve`` for, which universe it
  writes, which row, what it says) through the real parser and the real
  ``dispatch()`` with a RECORDING MMR and a real ``UniverseAccessor`` on a temp
  DuckDB file;
* what the command MEANS end to end, through the real SDK, the real service
  methods and a scripted IB (``catalogue_harness``).

Tests marked ``xfail(strict)`` assert the CORRECT behaviour and name the
registered defect that makes them fail today (BUG-70, BUG-91, BUG-97).
"""
from __future__ import annotations

import argparse

import pytest

from catalogue_harness import (
    AAPL_PUT, AMD, BHP_ADR, BHP_ASX, ES_DEC, EURGBP, LIBRARY, STM_MILAN, STM_PARIS, TOKYO_4391,
    Service, catalogue_config, definition, json_cli, listings, run_cli, sdk_for, stored, stored_ids,
)
from trader import mmr_cli
from trader.data.universe import Universe, UniverseAccessor

AIG_SMART = dict(con_id=61319701, symbol='AIG', exchange='SMART', primary='NYSE', currency='USD',
                 valid='SMART,NYSE')
AIG_HOME = dict(con_id=61319701, symbol='AIG', exchange='NYSE', primary='NYSE', currency='USD',
                valid='SMART,NYSE')


class RecordingMMR:
    """The SDK as the handler sees it: ``resolve`` records the question and answers from a
    script. Used where the handler's own decision is under test, not the resolver's."""

    def __init__(self, answers=None):
        self.answers = answers or {}
        self.questions = []

    def resolve(self, symbol, sec_type='STK', exchange='', universe='', currency=''):
        self.questions.append(dict(symbol=symbol, sec_type=sec_type, exchange=exchange,
                                   universe=universe, currency=currency))
        answer = self.answers.get(symbol, [])
        if isinstance(answer, Exception):
            raise answer
        return list(answer)


@pytest.fixture
def db(tmp_path, monkeypatch):
    """A temp catalogue that the handler's own accessor (built from Container config) opens."""
    path = str(tmp_path / 'catalogue.duckdb')
    catalogue_config(monkeypatch, path)
    return path


def seed(db, **universes):
    """Write universes through an accessor of another process (not the handler's)."""
    accessor = UniverseAccessor(db, LIBRARY)
    for name, rows in universes.items():
        accessor.update(Universe(name, list(rows)))
    return accessor


def names(db):
    return UniverseAccessor(db, LIBRARY).list_universes()


# ---------------------------------------------------------------------------
# no action / unknown action
# ---------------------------------------------------------------------------

def test_without_an_action_the_usage_is_shown_and_nothing_is_written(db, capsys):
    seed(db, watch=[definition(**BHP_ASX)])
    out = run_cli(RecordingMMR(), capsys, 'universe')
    assert out == 'Usage: universe list|show|create|delete|add|remove|import'
    assert names(db) == ['watch'] and stored(db, 'watch') == [definition(**BHP_ASX)]


def test_an_action_the_handler_does_not_know_is_named_and_nothing_is_written(db, capsys):
    """Unreachable through the parser (argparse refuses the word first); reachable from any
    caller that builds the namespace itself."""
    seed(db, watch=[definition(**BHP_ASX)])
    capsys.readouterr()
    mmr_cli._handle_universe(RecordingMMR(), argparse.Namespace(uni_action='purge', name='watch'))
    assert 'Unknown universe action: purge' in ' '.join(capsys.readouterr().out.split())
    assert stored(db, 'watch') == [definition(**BHP_ASX)]


def test_the_alias_u_reaches_the_same_handler(db, capsys):
    seed(db, watch=[definition(**BHP_ASX)])
    assert json_cli(RecordingMMR(), capsys, 'u', 'list')['data'] == {'watch': 1}


# ---------------------------------------------------------------------------
# list / show
# ---------------------------------------------------------------------------

def test_list_counts_the_rows_of_every_visible_universe(db, capsys):
    seed(db, watch=[definition(**BHP_ASX), definition(**BHP_ADR)], portfolio=[definition(**AMD)],
         empty=[], _hidden=[definition(**STM_PARIS)])
    document = json_cli(RecordingMMR(), capsys, 'universe', 'list')
    assert document == {'data': {'portfolio': 1, 'empty': 0, 'watch': 2}, 'title': 'Universes'}
    # ... in the order resolution reads them (portfolio ahead of the rest)
    assert list(document['data']) == ['portfolio', 'empty', 'watch']


def test_show_gives_the_identity_of_every_stored_row(db, capsys):
    """A future, a stock and a currency pair: what an operator can read back is conId, symbol,
    security type, both venue fields and the currency of each row, in STORED order - which here
    is not the order of any one column, up or down, so a listing sorted by one of them shows."""
    rows = [definition(**ES_DEC), definition(long_name='BHP GROUP LTD', **BHP_ASX), definition(**EURGBP)]
    seed(db, mixed=rows)
    document = json_cli(RecordingMMR(), capsys, 'universe', 'show', 'mixed')
    assert document['title'] == 'Universe: mixed'
    assert document['data'] == [
        {'conId': 495512563, 'symbol': 'ES', 'secType': 'FUT', 'exchange': 'CME', 'primaryExchange': '',
         'currency': 'USD', 'longName': ''},
        {'conId': 4036812, 'symbol': 'BHP', 'secType': 'STK', 'exchange': 'ASX', 'primaryExchange': 'ASX',
         'currency': 'AUD', 'longName': 'BHP GROUP LTD'},
        {'conId': 12087807, 'symbol': 'EUR', 'secType': 'CASH', 'exchange': 'IDEALPRO', 'primaryExchange': '',
         'currency': 'GBP', 'longName': ''},
    ]


@pytest.mark.parametrize('name', ['empty', 'never_created'])
def test_show_of_a_universe_with_no_rows_says_so_and_creates_nothing(db, capsys, name):
    seed(db, empty=[], watch=[definition(**BHP_ASX)])
    assert run_cli(RecordingMMR(), capsys, 'universe', 'show', name) == f'Universe "{name}" is empty'
    assert names(db) == ['empty', 'watch']


# ---------------------------------------------------------------------------
# create / delete
# ---------------------------------------------------------------------------

def test_create_makes_an_empty_universe_and_leaves_the_others_alone(db, capsys):
    seed(db, watch=[definition(**BHP_ASX)])
    assert run_cli(RecordingMMR(), capsys, 'universe', 'create', 'asx_watch') == 'Created universe: asx_watch'
    assert names(db) == ['asx_watch', 'watch']
    assert stored(db, 'asx_watch') == [] and stored(db, 'watch') == [definition(**BHP_ASX)]


@pytest.mark.xfail(strict=True, reason='BUG-97: `universe create` over an existing name writes an empty '
                                       'universe over it and says "Created" (owner decision 23)')
@pytest.mark.parametrize('name', ['portfolio', 'watch'])
def test_create_over_an_existing_universe_does_not_empty_it(db, capsys, name):
    """`mmr universe create portfolio` on a live catalogue: every row that universe held is
    still there afterwards (whether the command refuses or does nothing is the owner's)."""
    rows = [definition(**BHP_ASX), definition(**AMD)]
    seed(db, **{name: rows})
    run_cli(RecordingMMR(), capsys, 'universe', 'create', name)
    assert stored(db, name) == rows


@pytest.mark.parametrize('answer', ['n', '', 'N', 'no', 'yes', ' y'])
def test_delete_without_a_plain_yes_deletes_nothing(db, capsys, monkeypatch, answer):
    seed(db, watch=[definition(**BHP_ASX)], other=[definition(**AMD)])
    prompts = []
    monkeypatch.setattr('builtins.input', lambda prompt='': prompts.append(prompt) or answer)
    assert run_cli(RecordingMMR(), capsys, 'universe', 'delete', 'watch') == 'Cancelled'
    assert prompts == ['Delete universe "watch"? [y/N] ']        # the question names what would go
    assert stored(db, 'watch') == [definition(**BHP_ASX)] and names(db) == ['other', 'watch']


@pytest.mark.parametrize('answer', ['y', 'Y'])
def test_delete_confirmed_removes_that_universe_and_only_that_one(db, capsys, monkeypatch, answer):
    seed(db, watch=[definition(**BHP_ASX)], other=[definition(**AMD)])
    monkeypatch.setattr('builtins.input', lambda prompt='': answer)
    assert run_cli(RecordingMMR(), capsys, 'universe', 'delete', 'watch') == 'Deleted universe: watch'
    assert names(db) == ['other'] and stored(db, 'other') == [definition(**AMD)]


# ---------------------------------------------------------------------------
# add: the handler's own decisions
# ---------------------------------------------------------------------------

def test_add_stores_the_resolved_row_in_the_named_universe_and_nowhere_else(db, capsys):
    row = definition(**BHP_ASX)
    seed(db, portfolio=[definition(**AMD)], other=[])
    out = run_cli(RecordingMMR({'BHP': [row]}), capsys, 'universe', 'add', 'asx_watch', 'BHP')
    assert out == 'Added BHP (conId=4036812, exchange=ASX) to asx_watch'
    assert stored(db, 'asx_watch') == [row]                       # the whole row, every field
    assert stored(db, 'portfolio') == [definition(**AMD)] and stored(db, 'other') == []
    assert names(db) == ['portfolio', 'asx_watch', 'other']


def test_add_reports_the_listing_venue_or_the_route_when_there_is_none(db, capsys):
    """What the operator is told names the row that was stored: its conId and its listing
    venue (the route for an instrument with no listing venue, e.g. a currency pair)."""
    mmr = RecordingMMR({'AMD': [definition(**AMD)], 'EUR': [definition(**EURGBP)]})
    out = run_cli(mmr, capsys, 'universe', 'add', 'mixed', 'AMD', 'EUR')
    assert 'Added AMD (conId=4391, exchange=NASDAQ) to mixed' in out
    assert 'Added EUR (conId=12087807, exchange=IDEALPRO) to mixed' in out


@pytest.mark.parametrize('argv,expected', [
    ((), dict(sec_type='STK', exchange='', currency='')),
    (('--exchange', 'ASX', '--currency', 'AUD'), dict(sec_type='STK', exchange='ASX', currency='AUD')),
    (('--sectype', 'FUT', '--exchange', 'CME', '--currency', 'USD'),
     dict(sec_type='FUT', exchange='CME', currency='USD')),
    (('--sectype', 'CASH',), dict(sec_type='CASH', exchange='', currency='')),
    (('--currency', 'EUR'), dict(sec_type='STK', exchange='', currency='EUR')),
])
def test_add_asks_for_each_symbol_with_the_hints_as_typed(db, capsys, argv, expected):
    mmr = RecordingMMR()
    run_cli(mmr, capsys, 'universe', 'add', 'watch', 'BHP', 'STM', *argv)
    assert mmr.questions == [dict(symbol='BHP', universe='', **expected),
                             dict(symbol='STM', universe='', **expected)]


def test_add_appends_to_what_the_universe_already_holds(db, capsys):
    seed(db, watch=[definition(**AMD)])
    run_cli(RecordingMMR({'BHP': [definition(**BHP_ASX)]}), capsys, 'universe', 'add', 'watch', 'BHP')
    assert stored(db, 'watch') == [definition(**AMD), definition(**BHP_ASX)]


def test_add_skips_a_symbol_that_does_not_resolve_and_stores_the_others(db, capsys):
    mmr = RecordingMMR({'BHP': [definition(**BHP_ASX)], 'STM': [definition(**STM_PARIS)]})
    out = run_cli(mmr, capsys, 'universe', 'add', 'watch', 'BHP', 'NOPE', 'STM')
    assert stored_ids(db, 'watch') == [(4036812, 'ASX', 'AUD'), (1001, 'SBF', 'EUR')]
    assert 'Could not resolve: NOPE (try --exchange ASX --currency AUD if this is an Australian listing)' in out
    assert [q['symbol'] for q in mmr.questions] == ['BHP', 'NOPE', 'STM']


def test_add_gives_no_exchange_hint_when_an_exchange_was_stated(db, capsys):
    out = run_cli(RecordingMMR(), capsys, 'universe', 'add', 'watch', 'NOPE', '--exchange', 'ASX',
                  '--currency', 'AUD')
    assert out == 'Could not resolve: NOPE'
    assert names(db) == []                                        # nothing resolved, nothing created


@pytest.mark.parametrize('argv,warned', [
    (('--exchange', 'ASX'), True),
    (('--exchange', 'ASX', '--currency', 'AUD'), False),
    (('--currency', 'AUD'), False),
    ((), False),
])
def test_add_warns_about_an_exchange_without_a_currency(db, capsys, argv, warned):
    out = run_cli(RecordingMMR({'BHP': [definition(**BHP_ASX)]}), capsys, 'universe', 'add', 'watch', 'BHP', *argv)
    assert ('Warning: --exchange ASX given without --currency.' in out) is warned
    assert stored_ids(db, 'watch') == [(4036812, 'ASX', 'AUD')]   # a warning, never a refusal


def test_add_stops_at_a_lost_connection_keeping_what_it_had_stored(db, capsys):
    mmr = RecordingMMR({'BHP': [definition(**BHP_ASX)], 'STM': ConnectionError('Not connected'),
                        'AMD': [definition(**AMD)]})
    out = run_cli(mmr, capsys, 'universe', 'add', 'watch', 'BHP', 'STM', 'AMD')
    assert 'Cannot resolve symbols: trader_service not connected' in out
    assert stored_ids(db, 'watch') == [(4036812, 'ASX', 'AUD')]
    assert [q['symbol'] for q in mmr.questions] == ['BHP', 'STM']  # AMD is not attempted


def test_add_reports_a_refused_symbol_and_carries_on_with_the_next(db, capsys):
    refusal = ValueError("'4391' is ambiguous: it is the conId of AMD (NASDAQ) and could also be a ticker.")
    mmr = RecordingMMR({'4391': refusal, 'BHP': [definition(**BHP_ASX)]})
    out = run_cli(mmr, capsys, 'universe', 'add', 'watch', '4391', 'BHP')
    assert "Error resolving 4391: '4391' is ambiguous" in out
    assert stored_ids(db, 'watch') == [(4036812, 'ASX', 'AUD')]


# ---------------------------------------------------------------------------
# add: what the command means, through the real SDK and service
# ---------------------------------------------------------------------------

def test_add_with_hints_stores_the_one_listing_they_name(db, capsys):
    """IB lists BHP in Sydney and New York; `--exchange ASX --currency AUD` names one."""
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(BHP_ADR, BHP_ASX))
    out = run_cli(sdk_for(service), capsys, 'universe', 'add', 'asx_watch', 'BHP', '--exchange', 'ASX',
                  '--currency', 'AUD')
    assert stored_ids(db, 'asx_watch') == [(4036812, 'ASX', 'AUD')]
    assert out == 'Added BHP (conId=4036812, exchange=ASX) to asx_watch'
    assert service.asked_of_ib() == [('BHP', 'STK', 'ASX', 'AUD')]
    assert names(db) == ['asx_watch']


@pytest.mark.parametrize('sec_type,row', [('FUT', ES_DEC), ('OPT', AAPL_PUT), ('CASH', EURGBP)])
def test_add_asks_ib_for_the_security_type_typed_and_stores_that_row(db, capsys, sec_type, row):
    """`universe add NAME SYM --sectype T`: the row stored has that security type, with the
    multiplier and currency IB reported for it."""
    service = Service(UniverseAccessor(db, LIBRARY),
                      ib=lambda contract: listings(row)(contract) if contract.secType == sec_type else [])
    symbol = 'EURGBP' if sec_type == 'CASH' else row['symbol']
    run_cli(sdk_for(service), capsys, 'universe', 'add', 'derivs', symbol, '--sectype', sec_type)
    assert [c.secType for c in service.ib_requests] == [sec_type]
    assert stored(db, 'derivs') == [definition(**row)]
    kept, = stored(db, 'derivs')
    assert (kept.secType, kept.multiplier, kept.currency) == (sec_type, row.get('multiplier', ''), row['currency'])


def test_today_add_of_an_instrument_stored_twice_adds_the_row_resolution_ranks_first(db, capsys):
    """AIG is in `portfolio` (the SMART row) and in `downloads` (the home-listing row): one
    instrument, two stored rows. TODAY's precedence and TODAY's local-first lookup, pinned by
    name: the catalogue answers the ticker (IB is not asked), the row added is the one
    resolution puts first (`portfolio` ahead of other universes), and exactly one row is added.
    Which row SHOULD win when stored rows of one conId differ, and whether IB is consulted
    about a ticker the catalogue holds, are owner decision 19."""
    accessor = seed(db, portfolio=[definition(**AIG_SMART)], downloads=[definition(**AIG_HOME)])
    service = Service(accessor)
    out = run_cli(sdk_for(service), capsys, 'universe', 'add', 'watch', 'AIG')
    assert stored(db, 'watch') == [definition(**AIG_SMART)]
    assert out == 'Added AIG (conId=61319701, exchange=NYSE) to watch'
    assert service.ib_requests == []                              # the catalogue answered


@pytest.mark.xfail(strict=True, reason='BUG-70: `universe add` stores the first of several distinct '
                                       'listings IB returns and reports "Added"')
def test_add_of_a_ticker_with_two_listings_is_refused_naming_both(db, capsys):
    """IB answers `BHP` with two conIds (the ADR and the Sydney listing). Nothing may be stored
    - a stored row answers every later unhinted `buy BHP` - and both listings are named."""
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(BHP_ADR, BHP_ASX))
    out = run_cli(sdk_for(service), capsys, 'universe', 'add', 'watch', 'BHP')
    assert stored_ids(db, 'watch') == [], 'one of two distinct listings was stored without a refusal'
    assert '4721' in out and '4036812' in out


@pytest.mark.xfail(strict=True, reason='BUG-70: two instruments under one ticker and one currency: '
                                       '`universe add` stores the first and reports "Added"')
def test_add_of_two_instruments_sharing_ticker_and_currency_is_refused(db, capsys):
    """STM in Paris and in Milan, both EUR: a currency hint does not choose between them."""
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(STM_PARIS, STM_MILAN))
    out = run_cli(sdk_for(service), capsys, 'universe', 'add', 'eu_watch', 'STM', '--currency', 'EUR')
    assert stored_ids(db, 'eu_watch') == []
    assert '1001' in out and '1002' in out


@pytest.mark.xfail(strict=True, reason='BUG-70: resolve() does not apply the currency hint to a catalogue '
                                       'hit, so `universe add --currency USD` stores the local AUD listing')
def test_add_with_a_currency_hint_never_stores_a_listing_in_another_currency(db, capsys):
    accessor = seed(db, portfolio=[definition(**BHP_ASX)])
    service = Service(accessor, ib=listings(BHP_ADR, BHP_ASX))
    run_cli(sdk_for(service), capsys, 'universe', 'add', 'us_watch', 'BHP', '--currency', 'USD')
    assert all(row.currency == 'USD' for row in stored(db, 'us_watch')), \
        'a non-USD listing was stored for --currency USD'


@pytest.mark.xfail(strict=True, reason='BUG-70: `universe add --sectype FUT` stores the first of the contract '
                                       'months IB lists; the row then decides which expiry the symbol trades')
@pytest.mark.parametrize('first', [0, 1, 2])
def test_add_of_a_future_with_several_contract_months_stores_none_of_them(db, capsys, first):
    """ES has a contract per quarter. Whichever IB lists first, none is stored: a stored row
    cannot even say which month it is, and from then on it is what `ES` means."""
    months = [dict(ES_DEC, con_id=con_id) for con_id in (500, 501, 502)]
    months = months[first:] + months[:first]
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(*months))
    out = run_cli(sdk_for(service), capsys, 'universe', 'add', 'fut', 'ES', '--sectype', 'FUT')
    assert stored_ids(db, 'fut') == []
    assert all(str(month['con_id']) in out for month in months)


# ---------------------------------------------------------------------------
# remove
# ---------------------------------------------------------------------------

def test_remove_takes_out_that_ticker_and_keeps_every_other_row(db, capsys):
    seed(db, watch=[definition(**AMD), definition(**BHP_ASX), definition(**STM_PARIS)],
         other=[definition(**BHP_ASX)])
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', 'BHP')
    assert out.startswith('Removed BHP') and out.endswith('from watch')    # says what went, and from where
    assert stored(db, 'watch') == [definition(**AMD), definition(**STM_PARIS)]
    assert stored(db, 'other') == [definition(**BHP_ASX)]         # the same instrument elsewhere stays


def test_remove_takes_out_every_stored_row_of_that_instrument(db, capsys):
    """One conId stored twice in a universe (two routing rows): both go."""
    seed(db, watch=[definition(**AIG_SMART), definition(**AMD), definition(**AIG_HOME)])
    run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', 'AIG')
    assert stored(db, 'watch') == [definition(**AMD)]


def test_remove_reads_a_digits_only_symbol_as_a_ticker_never_as_a_conid(db, capsys):
    """`universe remove jp 4391` removes the Tokyo listing whose TICKER is 4391 and leaves AMD,
    whose conId is 4391."""
    seed(db, jp=[definition(**AMD), definition(**TOKYO_4391)])
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'jp', '4391')
    assert out.startswith('Removed 4391') and out.endswith('from jp')
    assert stored(db, 'jp') == [definition(**AMD)]


def test_remove_of_a_ticker_the_universe_does_not_hold_changes_nothing(db, capsys):
    seed(db, watch=[definition(**AMD)])
    assert run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', 'BHP') == 'Symbol "BHP" not found in watch'
    assert stored(db, 'watch') == [definition(**AMD)]


@pytest.mark.parametrize('name', ['empty', 'never_created'])
def test_remove_from_a_universe_with_no_rows_says_so_and_creates_nothing(db, capsys, name):
    seed(db, empty=[])
    assert run_cli(RecordingMMR(), capsys, 'universe', 'remove', name, 'BHP') == f'Universe "{name}" is empty'
    assert names(db) == ['empty']


@pytest.mark.parametrize('first', ['adr', 'asx'])
def test_remove_with_two_listings_under_one_ticker_takes_out_at_most_one_instrument(db, capsys, first):
    """Holds today and after any fix of BUG-97 (refuse, or name what went): with the ADR and the
    Sydney listing - the latter stored twice, with two routes - under one ticker, `universe
    remove watch BHP` never empties the ticker. At most ONE instrument goes; every row of the
    other listing and of every other instrument is still there, in its place; and no other
    universe is touched."""
    adr, asx, asx_smart = definition(**BHP_ADR), definition(**BHP_ASX), definition(**dict(BHP_ASX, exchange='SMART'))
    rows = [definition(**AMD), adr, asx, asx_smart] if first == 'adr' else [definition(**AMD), asx, adr, asx_smart]
    seed(db, watch=rows, other=[asx, adr])
    run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', 'BHP')
    kept = stored(db, 'watch')
    removed = {row.conId for row in rows} - {row.conId for row in kept}
    assert len(removed) <= 1, f'one command removed {len(removed)} instruments: conIds {sorted(removed)}'
    assert kept == [row for row in rows if row.conId not in removed]
    assert stored(db, 'other') == [asx, adr]


@pytest.mark.xfail(strict=True, reason='BUG-97: `universe remove` with two listings under one ticker removes '
                                       'the first and says "Removed BHP" without saying which (owner decision 23)')
@pytest.mark.parametrize('first', ['adr', 'asx'])
def test_remove_with_two_listings_under_one_ticker_never_drops_one_unnamed(db, capsys, first):
    """Whatever is removed is named by conId in what the operator is told (or nothing is)."""
    rows = [definition(**BHP_ADR), definition(**BHP_ASX)]
    if first == 'asx':
        rows.reverse()
    seed(db, watch=rows)
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', 'BHP')
    removed = {row.conId for row in rows} - {row.conId for row in stored(db, 'watch')}
    assert all(str(con_id) in out for con_id in removed), \
        f'conId {sorted(removed)} was removed and the answer does not name it: {out!r}'


# ---------------------------------------------------------------------------
# import
# ---------------------------------------------------------------------------

CSV = ('symbol,exchange,conId,secType,primaryExchange,currency\n'
       'AMD,SMART,4391,STK,NASDAQ,USD\n'
       'BHP,ASX,4036812,STK,ASX,AUD\n')


def test_import_adds_the_rows_of_the_file_to_what_the_universe_holds(db, capsys, tmp_path):
    """The identity columns of each CSV row are in the stored row, in file order, AFTER the rows
    the universe already had (an import adds; it never replaces)."""
    seed(db, imported=[definition(**STM_PARIS)], other=[definition(**STM_MILAN)])
    (tmp_path / 'symbols.csv').write_text(CSV)
    out = run_cli(RecordingMMR(), capsys, 'universe', 'import', 'imported', str(tmp_path / 'symbols.csv'))
    assert out == 'Imported 2 symbols into imported'
    kept, amd, bhp = stored(db, 'imported')
    assert kept == definition(**STM_PARIS)
    assert (amd.symbol, amd.exchange, str(amd.conId), amd.secType, amd.primaryExchange, amd.currency) == (
        'AMD', 'SMART', '4391', 'STK', 'NASDAQ', 'USD')
    assert (bhp.symbol, bhp.exchange, str(bhp.conId), bhp.secType, bhp.primaryExchange, bhp.currency) == (
        'BHP', 'ASX', '4036812', 'STK', 'ASX', 'AUD')
    assert stored(db, 'other') == [definition(**STM_MILAN)]


def test_import_of_a_file_that_does_not_exist_says_so_and_writes_nothing(db, capsys, tmp_path):
    seed(db, watch=[definition(**AMD)])
    missing = tmp_path / 'missing.csv'
    out = run_cli(RecordingMMR(), capsys, 'universe', 'import', 'imported', str(missing))
    assert out.replace(' ', '') == f'Filenotfound:{missing}'.replace(' ', '')
    assert names(db) == ['watch']


def test_import_of_a_header_with_no_rows_adds_nothing(db, capsys, tmp_path):
    seed(db, imported=[definition(**AMD)])
    (tmp_path / 'empty.csv').write_text('symbol,exchange,conId,secType,primaryExchange,currency\n')
    out = run_cli(RecordingMMR(), capsys, 'universe', 'import', 'imported', str(tmp_path / 'empty.csv'))
    assert out == 'Imported 0 symbols into imported'
    assert stored(db, 'imported') == [definition(**AMD)]


@pytest.mark.xfail(strict=True, reason='BUG-91: `universe import` builds every field from csv text, so the '
                                       'stored conId is the str "4391" and no integer lookup finds the row')
def test_an_imported_row_has_an_integer_conid(db, capsys, tmp_path):
    """After the import the conId of each stored row is an int (or the import stored nothing):
    resolve(4391), approve and the numeric-symbol guard all look rows up by int."""
    (tmp_path / 'symbols.csv').write_text(CSV)
    run_cli(RecordingMMR(), capsys, 'universe', 'import', 'imported', str(tmp_path / 'symbols.csv'))
    assert [type(row.conId) for row in stored(db, 'imported')] in ([int, int], [])


@pytest.mark.xfail(strict=True, reason='BUG-91: `universe import` stores a row with no conId, security type '
                                       'or currency when the file has no such column')
def test_an_import_never_stores_a_row_without_an_identity(db, capsys, tmp_path):
    """A CSV with only a `symbol` column: nothing without a positive integer conId and a
    non-blank symbol, security type and currency enters the catalogue (X03 property 3)."""
    (tmp_path / 'tickers.csv').write_text('symbol\nAMD\nBHP\n')
    run_cli(RecordingMMR(), capsys, 'universe', 'import', 'imported', str(tmp_path / 'tickers.csv'))
    for row in stored(db, 'imported'):
        assert type(row.conId) is int and row.conId > 0, f'conId {row.conId!r}'
        assert row.symbol and row.secType and row.currency


@pytest.mark.xfail(strict=True, reason='BUG-91: a row imported without a conId is stored with conId "" and the '
                                       'conId -> ticker map behind `mmr data summary` raises on int("")')
def test_the_data_summary_name_map_survives_an_import_without_a_conid_column(db, capsys, tmp_path):
    (tmp_path / 'tickers.csv').write_text('symbol\nAMD\n')
    seed(db, watch=[definition(**BHP_ASX)])
    run_cli(RecordingMMR(), capsys, 'universe', 'import', 'imported', str(tmp_path / 'tickers.csv'))
    assert mmr_cli._conid_symbol_map(UniverseAccessor(db, LIBRARY)) == {4036812: 'BHP'}


@pytest.mark.xfail(strict=True, reason='BUG-91: an imported row answers the ticker with a text conId that no '
                                       'order accepts, and hides IB\'s answer for that ticker')
def test_an_imported_ticker_can_be_traded(db, capsys, tmp_path):
    """`mmr universe import` then `mmr buy AMD`: the order goes out for conId 4391. Today the
    text row answers the ticker, the order path refuses it ('No exact contract') and IB is
    never asked."""
    (tmp_path / 'symbols.csv').write_text(CSV)
    run_cli(RecordingMMR(), capsys, 'universe', 'import', 'imported', str(tmp_path / 'symbols.csv'))
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(AMD, TOKYO_4391))
    run_cli(sdk_for(service), capsys, 'buy', 'AMD', '--market', '--quantity', '1')
    assert service.sent_conids() == [4391]
