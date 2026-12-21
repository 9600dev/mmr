"""`mmr universe remove NAME SYMBOL [--conid N]`: which rows go. (BUG-97, owner decision 9)

Decision 9: "remove with two listings lists conIds and requires --conid". Before it, the
command removed the FIRST stored listing of the ticker and answered 'Removed BHP from watch'
without saying which; a later bare `sell BHP` then meant the other one.

The rules, each held below:

1. One listing under the ticker in that universe: as it always was - every row of that
   conId goes (an instrument stored with two routes goes whole), 'Removed SYMBOL from NAME'.
2. Several listings and no `--conid`: nothing is removed; each listing is named (conId,
   listing venue, currency, security type); `--conid` is asked for; exit status 1.
3. `--conid N`: the rows whose ticker is the text AND whose conId is N - or the decimal text
   of N, which is how `universe import` stored it - go; 'Removed SYMBOL (conId N) from NAME'.
   No such row: nothing removed, said, exit status 1.
4. No other universe is touched and nothing is asked of trader_service.

Three wrong implementations, each failing a test here by name:

* `--conid` matched without the symbol (removes another ticker's row):
  ``test_conid_of_another_tickers_row_removes_nothing``;
* the first listing removed when no `--conid` is given (what it did):
  ``test_two_listings_without_conid_removes_nothing_and_names_each``;
* a text conId not matched by `--conid`:
  ``test_conid_removes_a_row_whose_stored_conid_is_text``.
"""
from __future__ import annotations

import dataclasses
import itertools

import pytest

from catalogue_harness import AMD, BHP_ADR, BHP_ASX, MemoryStore, definition, run_cli
from trader import mmr_cli
from trader.data import universe as universe_module

AIG_SMART = dict(con_id=61319701, symbol='AIG', exchange='SMART', primary='NYSE', currency='USD',
                 valid='SMART,NYSE')
AIG_HOME = dict(con_id=61319701, symbol='AIG', exchange='NYSE', primary='NYSE', currency='USD',
                valid='SMART,NYSE')
BH = dict(con_id=316162093, symbol='BH', exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE')
BRK_A = dict(con_id=72063588, symbol='BRK A', exchange='SMART', primary='NYSE', currency='USD',
             valid='SMART,NYSE')
BRK_B = dict(con_id=72063691, symbol='BRK B', exchange='SMART', primary='NYSE', currency='USD',
             valid='SMART,NYSE')

ADR = definition(**BHP_ADR)                                        # BHP: two listings ...
ASX = definition(**BHP_ASX)
ASX_SMART = definition(**dict(BHP_ASX, exchange='SMART'))          # ... one of them stored with two routes
AIG_1, AIG_2 = definition(**AIG_SMART), definition(**AIG_HOME)     # one listing, two routes
AMD_TEXT = dataclasses.replace(definition(**AMD), conId='4391')    # as `universe import` stored it (BUG-91)
BIGLARI = definition(**BH)                                         # a ticker that is a prefix of BHP
CLASS_A, CLASS_B = definition(**BRK_A), definition(**BRK_B)        # class shares: a space in the ticker

POOL = [BIGLARI, ADR, AIG_1, ASX, AMD_TEXT, CLASS_A, ASX_SMART, CLASS_B, AIG_2]
SYMBOLS = ['BHP', 'AIG', 'AMD', 'BRK B', 'BRK A', 'BH', 'BRK', 'bhp', '4391', 'NOPE']
CONIDS = [None, 4721, 4036812, 61319701, 4391, 72063588, 72063691, 316162093, 0, -1, 5]


class Told:
    """One command: what it printed, the exit status a one-shot `mmr` would return, what the
    universes hold afterwards, and what it asked the SDK."""

    def __init__(self, out, status, store, asked):
        self.out, self.status, self.store, self.asked = out, status, store, asked

    def kept(self, name='watch'):
        return self.store.rows(name)


class NoService:
    """The SDK as this command may use it: not at all."""

    # Not the command's doing and not a request: since fix unit D27 (BUG-90, decision 15) the
    # DISPATCHER looks, before any command, at the configuration the SDK object was built on
    # (`mmr._container.findings`) to print its one warning about a trader.yaml that is not
    # understood. This stand-in was built on none. Every other name is still refused, and
    # `asked` still records it.
    _container = None

    def __init__(self):
        self.asked = []

    def __getattr__(self, name):
        self.asked.append(name)
        raise AssertionError(f'`universe remove` asked the SDK for {name}')


@pytest.fixture
def remove(capsys, monkeypatch):
    holder = {}
    monkeypatch.setattr(universe_module, 'DuckDBObjectStore', lambda db_path: holder['store'])
    from catalogue_harness import catalogue_config
    catalogue_config(monkeypatch, '/nowhere/catalogue.duckdb')
    parser = mmr_cli.build_parser()
    codes = []
    real = mmr_cli._set_exit_code
    monkeypatch.setattr(mmr_cli, '_set_exit_code', lambda code=1: (codes.append(code), real(code))[1])

    def run(symbol, conid=None, rows=POOL, json=False) -> Told:
        holder['store'] = store = MemoryStore({'watch': rows, 'other': rows, 'watchlist': rows})
        del codes[:]
        sdk = NoService()
        argv = (['--json'] if json else []) + ['universe', 'remove', 'watch', symbol]
        if conid is not None:
            argv.append(f'--conid={conid}')
        out = run_cli(sdk, capsys, *argv, parser=parser)
        return Told(out, max(codes, default=0), store, sdk.asked)

    return run


def without(rows, *gone):
    return [row for row in rows if not any(row is g for g in gone)]


# ---------------------------------------------------------------------------
# rule 2: several listings, no --conid
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('rows', [[ADR, ASX], [ASX, ADR], POOL, list(reversed(POOL))],
                         ids=['adr first', 'asx first', 'pool', 'pool reversed'])
def test_two_listings_without_conid_removes_nothing_and_names_each(remove, rows):
    told = remove('BHP', rows=rows)
    assert told.kept() == rows, f'removed without being told which: {told.out}'
    assert 'conId 4721 (NYSE, USD, STK)' in told.out and 'conId 4036812 (ASX, AUD, STK)' in told.out
    assert '--conid' in told.out and 'Nothing removed' in told.out and 'Removed BHP' not in told.out
    assert told.status == 1


def test_the_refusal_names_each_listing_once_however_many_routes_it_is_stored_with(remove):
    told = remove('BHP')
    assert told.out.count('conId 4036812') == 1 and told.out.count('conId 4721') == 1
    assert '"BHP" names 2 listings in watch' in told.out


def test_the_refusal_is_one_failure_document_under_json(remove):
    import json
    document = json.loads(remove('BHP', json=True).out)
    assert document['success'] is False
    assert 'conId 4721 (NYSE, USD, STK)' in document['message'] and '--conid' in document['message']


def test_an_int_and_a_text_conid_under_one_ticker_are_two_stored_listings(remove):
    """AMD stored by `universe add` (conId 4391) and by `universe import` (conId '4391'):
    without `--conid` nothing is removed - before, the first went and the other stayed."""
    rows = [definition(**AMD), AMD_TEXT]
    told = remove('AMD', rows=rows)
    assert told.kept() == rows and told.status == 1 and '--conid' in told.out
    assert remove('AMD', 4391, rows=rows).kept() == []


# ---------------------------------------------------------------------------
# rule 1: one listing, as it always was
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('symbol,gone', [('AIG', (AIG_1, AIG_2)), ('AMD', (AMD_TEXT,)), ('BH', (BIGLARI,)),
                                         ('BRK B', (CLASS_B,)), ('BRK A', (CLASS_A,))])
def test_one_listing_goes_whole_and_is_answered_as_it_always_was(remove, symbol, gone):
    told = remove(symbol)
    assert told.kept() == without(POOL, *gone)
    assert told.out == f'Removed {symbol} from watch' and told.status == 0


@pytest.mark.parametrize('symbol', ['BRK', 'bhp', '4391', 'NOPE', 'BHP ', '4721'])
def test_a_text_that_is_no_stored_ticker_is_answered_as_it_always_was(remove, symbol):
    """The words and what is kept are as they always were. The exit status is 1 since 2026-12-21:
    a remove that removed nothing is a failure (it was a yellow line, status 0, and under --json
    nothing on standard output)."""
    told = remove(symbol)
    assert told.kept() == POOL and told.out == f'Symbol "{symbol}" not found in watch' and told.status == 1


# ---------------------------------------------------------------------------
# rule 3: --conid
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('conid,gone', [(4721, (ADR,)), (4036812, (ASX, ASX_SMART))])
def test_conid_removes_that_listing_of_the_ticker_and_says_which(remove, conid, gone):
    told = remove('BHP', conid)
    assert told.kept() == without(POOL, *gone)
    assert told.out == f'Removed BHP (conId {conid}) from watch' and told.status == 0


def test_conid_removes_a_row_whose_stored_conid_is_text(remove):
    told = remove('AMD', 4391)
    assert told.kept() == without(POOL, AMD_TEXT)
    assert told.out == 'Removed AMD (conId 4391) from watch' and told.status == 0


@pytest.mark.parametrize('symbol,conid', [('BH', 4721), ('BH', 4036812), ('BRK B', 72063588), ('BRK A', 72063691),
                                          ('AIG', 4721), ('BHP', 316162093), ('BHP', 61319701), ('AMD', 4721)])
def test_conid_of_another_tickers_row_removes_nothing(remove, symbol, conid):
    """`universe remove watch BH --conid 4721`: 4721 is a row of that universe - BHP's ADR - and
    not a row of BH. Nothing goes, the answer says so, exit status 1."""
    told = remove(symbol, conid)
    assert told.kept() == POOL, f'`remove watch {symbol} --conid {conid}` removed a row: {told.out}'
    assert f'No row of "{symbol}" with conId {conid} in watch' in told.out and 'nothing removed' in told.out
    assert told.status == 1


@pytest.mark.parametrize('conid', [0, -1, 5, 47210, 472])
def test_conid_that_is_no_row_removes_nothing_and_names_what_is_stored(remove, conid):
    told = remove('BHP', conid)
    assert told.kept() == POOL and told.status == 1
    assert f'No row of "BHP" with conId {conid} in watch' in told.out
    assert 'conId 4721 (NYSE, USD, STK)' in told.out and 'conId 4036812 (ASX, AUD, STK)' in told.out


def test_conid_with_a_text_that_is_no_stored_ticker_removes_nothing_and_fails(remove):
    """With `--conid` the operator named a row; that there is none is a failure, not the
    yellow 'not found' of a bare ticker."""
    told = remove('BRK', 72063691)
    assert told.kept() == POOL and told.status == 1
    assert told.out == 'No row of "BRK" with conId 72063691 in watch; nothing removed'


def test_conid_is_a_whole_number_or_the_command_is_not_run():
    parser = mmr_cli.build_parser()
    assert parser.parse_args(['universe', 'remove', 'watch', 'BHP']).conid is None
    assert parser.parse_args(['universe', 'remove', 'watch', 'BHP', '--conid', '4721']).conid == 4721
    assert parser.parse_args(['universe', 'remove', 'watch', 'BHP', '--conid', '-1']).conid == -1
    for text in ('BHP', '4721.0', ''):
        with pytest.raises(SystemExit):
            parser.parse_args(['universe', 'remove', 'watch', 'BHP', '--conid', text])


# ---------------------------------------------------------------------------
# every cell: what goes is exactly the rows named, or nothing
# ---------------------------------------------------------------------------

def _named(rows, symbol, conid):
    """The rules above, written a second time and row by row."""
    of_ticker = [row for row in rows if row.symbol == symbol]
    if conid is not None:
        return [row for row in of_ticker if str(row.conId) == str(conid)]
    listings = {str(type(row.conId)) + str(row.conId) for row in of_ticker}
    if len(listings) != 1:
        return []
    return [row for row in rows if row.conId == of_ticker[0].conId]


def test_for_every_ticker_and_every_conid_of_the_pool_what_goes_is_exactly_what_was_named(remove):
    """Every ticker of the pool (two listings, one of them with two routes; one listing with
    two routes; a row whose conId is text; two class shares; a ticker that is a prefix of
    another) and five texts that are no ticker, with no `--conid`, the conId of every row, 0, a
    negative number and a number that is no row's: 110 commands, each on a fresh copy."""
    removed_something = 0
    for symbol, conid in itertools.product(SYMBOLS, CONIDS):
        told = remove(symbol, conid)
        gone = _named(POOL, symbol, conid)
        assert told.kept() == without(POOL, *gone), (symbol, conid, told.out)
        assert told.kept('other') == POOL and told.kept('watchlist') == POOL        # rule 4
        assert told.asked == []
        if gone:
            removed_something += 1
            assert all(row.symbol == symbol for row in gone)
            assert told.status == 0 and told.out.startswith(f'Removed {symbol}') and told.out.endswith('from watch')
            assert (f'(conId {conid})' in told.out) == (conid is not None)
        else:
            assert 'Removed' not in told.out
            assert told.status == 1                 # nothing removed is a failure, whatever the reason
    assert removed_something == 12, removed_something


# ---------------------------------------------------------------------------
# the pure function
# ---------------------------------------------------------------------------

def test_rows_to_remove_hands_back_the_stored_objects_and_changes_nothing():
    rows = list(POOL)
    gone, listings = mmr_cli._rows_to_remove(rows, 'BHP', 4036812)
    assert [id(row) for row in gone] == [id(ASX), id(ASX_SMART)]
    assert [id(row) for row in listings] == [id(ADR), id(ASX)]                     # stored order, one per conId
    assert rows == POOL
    assert mmr_cli._rows_to_remove(rows, 'BHP', None) == ([], [ADR, ASX])
    assert mmr_cli._rows_to_remove(rows, 'BHP') == ([], [ADR, ASX])
    assert mmr_cli._rows_to_remove(rows, 'NOPE', None) == ([], [])
    assert mmr_cli._rows_to_remove([], 'BHP', 4721) == ([], [])
