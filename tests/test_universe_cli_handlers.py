"""`mmr universe ...`: every branch of the handler that writes the instrument catalogue.

Why this file exists (G100): the catalogue decides what a bare symbol trades -
`buy BHP` is answered by whichever BHP row is stored - and at bb94882 no test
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
registered defect that makes them fail today (BUG-91) or the decision
they wait for. The four about `universe add` storing the first of several
listings (BUG-70) wait for decision 19: fix unit U23 repaired the handler and
took the repair out again (2026-12-13), because the row it stores by accident
is, in some states, what lets a later exit go out
(tests/test_catalogue_writers_exits_at_the_broker.py). Their assertions are as
they were written.
"""
from __future__ import annotations

import argparse
import collections
import json

import pytest
from hypothesis import event, given, settings, strategies as st

from catalogue_harness import (
    AAPL_PUT, AMD, BAE_SYSTEMS, BCE, BCE_PR_A, BEFORE_FIRST_OF_TWO, BEFORE_LAST_OF_TWO, BHP_ADR, BHP_ASX, BOEING,
    DOTTED, ES_DEC, EURGBP, EVERY_PART, KINDS_IN_EVERY_DRAW, LIBRARY, LONGER_DOTTED, LONG_CLASS, LONG_ROOT,
    LONG_TICKERS, MAERSK_B, MARKED_TICKERS, MAX_TICKER, NEAR_TICKERS, ROGERS_B, ROGERS_NYSE, STM_MILAN, STM_PARIS,
    TOKYO_4391, MemoryStore, Service, after_the_dot, before_the_dot, catalogue_config, cuts, definition, dot_pieces,
    dotted_pool, dotted_tickers, first_word, idealpro, json_cli, kinds_of_dotted_part, kinds_of_part, listings,
    long_pool, marked_pool, near_changes, near_instruments, near_parts, near_pool, near_texts, proper_prefixes,
    run_cli, sdk_for, sixteen_characters, stems, stored, stored_ids,
)
from trader import mmr_cli
from trader.data import universe as universe_module
from trader.data.universe import Universe, UniverseAccessor

AIG_SMART = dict(con_id=61319701, symbol='AIG', exchange='SMART', primary='NYSE', currency='USD',
                 valid='SMART,NYSE')
AIG_HOME = dict(con_id=61319701, symbol='AIG', exchange='NYSE', primary='NYSE', currency='USD',
                valid='SMART,NYSE')
# Biglari Holdings: a ticker of its own, and a prefix of BHP.
BH = dict(con_id=316162093, symbol='BH', exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE')
HP = dict(con_id=9039, symbol='HP', exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE')
# Two class shares whose tickers share their first word; two listings of which one ticker is four
# of the other's five characters; a common stock and a preferred share whose ticker starts with it.
BRK_A = dict(con_id=72063588, symbol='BRK A', exchange='SMART', primary='NYSE', currency='USD',
             valid='SMART,NYSE')
BRK_B = dict(con_id=72063691, symbol='BRK B', exchange='SMART', primary='NYSE', currency='USD',
             valid='SMART,NYSE')
GOOGL = dict(con_id=208813719, symbol='GOOGL', exchange='SMART', primary='NASDAQ', currency='USD',
             valid='SMART,NASDAQ')
GOOG = dict(con_id=208813720, symbol='GOOG', exchange='SMART', primary='NASDAQ', currency='USD',
            valid='SMART,NASDAQ')
JPM = dict(con_id=1520593, symbol='JPM', exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE')
JPM_PRC = dict(con_id=344809106, symbol='JPM PRC', exchange='SMART', primary='NYSE', currency='USD',
               valid='SMART,NYSE')
# One character past the pool's longest ticker: Charles Schwab's common stock and two series of its
# preferred shares - eight characters, of which the two series have seven in common.
SCHW = dict(con_id=13977, symbol='SCHW', exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE')
SCHW_PRD = dict(con_id=418893644, symbol='SCHW PRD', exchange='SMART', primary='NYSE', currency='USD',
                valid='SMART,NYSE')
SCHW_PRJ = dict(con_id=481390232, symbol='SCHW PRJ', exchange='SMART', primary='NYSE', currency='USD',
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


@pytest.mark.parametrize('name', ['empty'])
def test_show_of_a_universe_with_no_rows_says_so_and_creates_nothing(db, capsys, name):
    """A STORED universe with no rows. (Until BUG-373 was repaired a name that was never created
    was answered the same way; that case is
    ``test_show_of_a_name_that_is_no_universe_says_so_and_fails`` now.)"""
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


@pytest.mark.parametrize('name', ['portfolio', 'watch'])
def test_create_over_an_existing_universe_does_not_empty_it(db, capsys, name):
    """`mmr universe create portfolio` on a live catalogue: every row that universe held is
    still there afterwards. The command refuses (BUG-97; owner decision 9, answered 2026-12-22)."""
    rows = [definition(**BHP_ASX), definition(**AMD)]
    seed(db, **{name: rows})
    out = run_cli(RecordingMMR(), capsys, 'universe', 'create', name)
    assert stored(db, name) == rows
    assert f'Universe "{name}" already exists (2 symbol(s)); nothing was changed' in ' '.join(out.split())


def test_create_over_an_empty_universe_is_refused_too_and_the_way_round_is_delete(db, capsys, monkeypatch):
    seed(db, watch=[], other=[definition(**AMD)])
    out = run_cli(RecordingMMR(), capsys, 'universe', 'create', 'watch')
    assert 'already exists (0 symbol(s))' in ' '.join(out.split()) and names(db) == ['other', 'watch']
    monkeypatch.setattr('builtins.input', lambda prompt='': 'y')
    run_cli(RecordingMMR(), capsys, 'universe', 'delete', 'watch')
    assert run_cli(RecordingMMR(), capsys, 'universe', 'create', 'watch') == 'Created universe: watch'
    assert stored(db, 'other') == [definition(**AMD)]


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
# delete: a name that is no universe's (BUG-373)
#
# The command asked 'Delete universe "NAME"? [y/N]' and, after a "y", printed 'Deleted universe:
# NAME' without looking whether a universe of that name is stored: `universe delete portfolo`
# was confirmed and reported as deleted, nothing was deleted, and the universe the operator
# meant was still there. Now:
#
# 1. a name that no stored universe has: nothing is asked, nothing is deleted, the answer is
#    'No universe named "NAME"; nothing deleted' - a failure, exit status 1;
# 2. a stored name is deleted as it always was: asked, deleted after "y", kept otherwise, exit
#    status 0 - whatever the universe holds (no rows at all included) and whatever its name
#    looks like (a name `universe list` hides included).
#
# Three wrong implementations, each failing a test here by name:
#
# * the look made AFTER the confirmation (asks, then fails):
#   ``test_delete_of_a_name_that_is_no_universe_asks_nothing_deletes_nothing_and_fails``;
# * "exists" read from the list that hides names beginning with an underscore:
#   ``test_delete_of_a_stored_universe_that_list_does_not_show_goes_as_it_always_did``;
# * "exists" read as "holds rows" (an empty universe can no longer be deleted):
#   ``test_delete_of_a_stored_universe_with_no_rows_goes_as_it_always_did``.
# ---------------------------------------------------------------------------

@pytest.fixture
def told(db, capsys, monkeypatch):
    """One command: ``(what it printed, the exit status a one-shot `mmr` would return, the
    confirmation prompts it showed)``. Every prompt is answered with ``answer``."""
    codes = []
    real = mmr_cli._set_exit_code
    monkeypatch.setattr(mmr_cli, '_set_exit_code', lambda code=1: (codes.append(code), real(code))[1])

    def run(*argv, answer='y'):
        prompts = []
        monkeypatch.setattr('builtins.input', lambda prompt='': prompts.append(prompt) or answer)
        del codes[:]
        out = run_cli(RecordingMMR(), capsys, *argv)
        return out, max(codes, default=0), prompts

    return run


def stored_names(db):
    """Every name the catalogue holds - the names `universe list` hides included."""
    return UniverseAccessor(db, LIBRARY).library.list_symbols()


@pytest.mark.parametrize('name', ['portfolo', 'watc', 'atch', 'watchlis', 'watchX', 'wtach', 'WATCH', 'never_made'])
def test_delete_of_a_name_that_is_no_universe_asks_nothing_deletes_nothing_and_fails(db, told, name):
    """`portfolio`, `watch` and `watchlist` exist; the name typed is none of them."""
    rows = dict(portfolio=[definition(**AMD)], watch=[definition(**BHP_ASX), definition(**STM_PARIS)],
                watchlist=[definition(**BHP_ADR)])
    seed(db, **rows)
    out, status, prompts = told('universe', 'delete', name)
    assert prompts == [], f'`universe delete {name}` asked for a confirmation of a delete it cannot make'
    assert out == f'No universe named "{name}"; nothing deleted'
    assert status == 1
    assert stored_names(db) == ['portfolio', 'watch', 'watchlist']
    assert all(stored(db, kept) == rows[kept] for kept in rows)


def test_delete_of_a_name_that_is_no_universe_is_one_failure_document_under_json(db, told):
    seed(db, watch=[definition(**BHP_ASX)])
    out, status, prompts = told('--json', 'universe', 'delete', 'watc')
    assert json.loads(out) == {'success': False, 'message': 'No universe named "watc"; nothing deleted'}
    assert status == 1 and prompts == [] and stored(db, 'watch') == [definition(**BHP_ASX)]


def test_delete_in_an_empty_catalogue_fails_the_same_way_and_stores_nothing(db, told):
    out, status, prompts = told('universe', 'delete', 'watch')
    assert (out, status, prompts) == ('No universe named "watch"; nothing deleted', 1, [])
    assert stored_names(db) == []


@pytest.mark.parametrize('answer, left', [('y', ['other']), ('n', ['other', 'watch'])])
def test_delete_of_a_stored_universe_is_asked_and_answered_as_it_always_was(db, told, answer, left):
    """Control: nothing that is deleted today stops being deleted, and nothing new is asked."""
    seed(db, watch=[definition(**BHP_ASX)], other=[definition(**AMD)])
    out, status, prompts = told('universe', 'delete', 'watch', answer=answer)
    assert prompts == ['Delete universe "watch"? [y/N] ']
    assert out == ('Deleted universe: watch' if answer == 'y' else 'Cancelled') and status == 0
    assert stored_names(db) == left and stored(db, 'other') == [definition(**AMD)]


def test_delete_of_a_stored_universe_with_no_rows_goes_as_it_always_did(db, told):
    """A universe `universe create` made and nothing was added to is a universe: it is stored,
    `universe list` counts it with 0, and `universe delete` takes it out."""
    seed(db, empty=[], watch=[definition(**BHP_ASX)])
    out, status, prompts = told('universe', 'delete', 'empty')
    assert (out, status, prompts) == ('Deleted universe: empty', 0, ['Delete universe "empty"? [y/N] '])
    assert stored_names(db) == ['watch']


def test_delete_of_a_stored_universe_that_list_does_not_show_goes_as_it_always_did(db, told):
    """`universe list` leaves out a name that begins with an underscore; the universe is stored
    all the same and was deletable by name. "Is there such a universe" is asked of the stored
    names themselves, so it still is."""
    seed(db, _scratch=[definition(**STM_PARIS)], watch=[definition(**BHP_ASX)])
    assert names(db) == ['watch'] and stored_names(db) == ['_scratch', 'watch']
    out, status, prompts = told('universe', 'delete', '_scratch')
    assert (out, status, prompts) == ('Deleted universe: _scratch', 0, ['Delete universe "_scratch"? [y/N] '])
    assert stored_names(db) == ['watch'] and stored(db, 'watch') == [definition(**BHP_ASX)]


# ---------------------------------------------------------------------------
# show: a name that is no universe's (the other half of BUG-373)
#
# `universe show NAME` answered 'Universe "NAME" is empty' for a name that was never stored -
# the accessor answers an empty universe for a missing key - so a mistyped name read as a
# universe that holds nothing. Now a name that no stored universe has is answered 'No universe
# named "NAME"', a failure (exit status 1); a stored universe with no rows still "is empty"
# (exit status 0), and a stored universe is shown whatever its name looks like. Nothing is
# written either way.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('name', ['portfolo', 'watc', 'atch', 'watchlis', 'watchX', 'wtach', 'WATCH', 'never_made'])
def test_show_of_a_name_that_is_no_universe_says_so_and_fails(db, told, name):
    seed(db, portfolio=[definition(**AMD)], watch=[definition(**BHP_ASX)], watchlist=[definition(**BHP_ADR)],
         empty=[])
    out, status, prompts = told('universe', 'show', name)
    assert out == f'No universe named "{name}"'
    assert status == 1 and prompts == []
    assert stored_names(db) == ['empty', 'portfolio', 'watch', 'watchlist']       # ... and none was made


def test_show_of_a_name_that_is_no_universe_is_one_failure_document_under_json(db, told):
    seed(db, watch=[definition(**BHP_ASX)])
    out, status, _ = told('--json', 'universe', 'show', 'watc')
    assert json.loads(out) == {'success': False, 'message': 'No universe named "watc"'}
    assert status == 1 and stored_names(db) == ['watch']


def test_show_of_a_stored_universe_with_no_rows_is_empty_and_no_failure(db, told):
    """Control: "is empty" is still the answer for a universe that exists and holds nothing."""
    seed(db, empty=[], watch=[definition(**BHP_ASX)])
    assert told('universe', 'show', 'empty') == ('Universe "empty" is empty', 0, [])
    assert stored_names(db) == ['empty', 'watch']


def test_show_of_a_stored_universe_that_list_does_not_show_gives_its_rows(db, told):
    """Control: a name beginning with an underscore is left out of `universe list` and is a
    stored universe all the same; `universe show` of it gave its rows and still does."""
    seed(db, _scratch=[definition(**STM_PARIS)], watch=[definition(**BHP_ASX)])
    out, status, _ = told('--json', 'universe', 'show', '_scratch')
    document = json.loads(out)
    assert document['title'] == 'Universe: _scratch' and status == 0
    assert [(row['conId'], row['symbol']) for row in document['data']] == [
        (STM_PARIS['con_id'], STM_PARIS['symbol'])]


# ---------------------------------------------------------------------------
# the universe NAME is a whole name
# ---------------------------------------------------------------------------

def test_delete_of_a_universe_leaves_the_universes_whose_names_hold_its_name(db, capsys, monkeypatch):
    """`watch`, `watchlist` and `my_watch` exist. `universe delete watch`, confirmed, deletes the
    universe of exactly that name: the two whose names start or end with it are still there,
    rows and all."""
    seed(db, watch=[definition(**BHP_ASX)], watchlist=[definition(**BHP_ADR)], my_watch=[definition(**AMD)])
    monkeypatch.setattr('builtins.input', lambda prompt='': 'y')
    assert run_cli(RecordingMMR(), capsys, 'universe', 'delete', 'watch') == 'Deleted universe: watch'
    assert names(db) == ['my_watch', 'watchlist']
    assert stored(db, 'watchlist') == [definition(**BHP_ADR)] and stored(db, 'my_watch') == [definition(**AMD)]


@pytest.mark.parametrize('name', ['watc', 'atch', 'watchlis', 'watchX', 'wtach'])
def test_no_universe_command_takes_a_name_near_a_universe_for_that_universe(db, capsys, monkeypatch, name):
    """`watch` and `watchlist` exist; the name typed is part of one of them, holds one, or is a
    keystroke away - and is neither. `universe remove NAME BHP` and `universe show NAME` answer
    that there is no universe of that name (BUG-373 for `show`; `remove` said "is empty" until
    2026-12-21, in yellow and with exit status 0), `universe delete NAME` deletes nothing, and `universe add NAME AMD` makes a universe
    of exactly that name: `watch` and `watchlist` hold what they held throughout."""
    watch, watchlist = [definition(**BHP_ASX), definition(**STM_PARIS)], [definition(**BHP_ADR)]
    seed(db, watch=watch, watchlist=watchlist)

    def untouched():
        return stored(db, 'watch') == watch and stored(db, 'watchlist') == watchlist

    removed = run_cli(RecordingMMR(), capsys, 'universe', 'remove', name, 'BHP')
    assert untouched(), f'`universe remove {name} BHP` removed BHP from a universe of another name'
    assert removed == f'No universe named "{name}"; nothing removed'
    assert run_cli(RecordingMMR(), capsys, 'universe', 'show', name) == f'No universe named "{name}"'
    monkeypatch.setattr('builtins.input', lambda prompt='': 'y')
    run_cli(RecordingMMR(), capsys, 'universe', 'delete', name)
    assert names(db) == ['watch', 'watchlist'], f'`universe delete {name}` deleted a universe'
    assert untouched()
    run_cli(RecordingMMR({'AMD': [definition(**AMD)]}), capsys, 'universe', 'add', name, 'AMD')
    assert stored(db, name) == [definition(**AMD)], f'`universe add {name} AMD` did not make the universe {name}'
    assert untouched(), f'`universe add {name} AMD` wrote into a universe of another name'


# ---------------------------------------------------------------------------
# add: the handler's own decisions
# ---------------------------------------------------------------------------

def test_add_stores_the_resolved_row_in_the_named_universe_and_nowhere_else(db, capsys):
    row = definition(**BHP_ASX)
    seed(db, portfolio=[definition(**AMD)], other=[])
    out = run_cli(RecordingMMR({'BHP': [row]}), capsys, 'universe', 'add', 'asx_watch', 'BHP')
    assert out == 'Added BHP (conId=4036812, exchange=ASX) to asx_watch There was no universe "asx_watch": it is made now. The others: other, portfolio'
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


def test_add_says_once_that_it_made_the_universe(db, capsys):
    """A misspelt name made a second universe without a word (2026-12-24)."""
    seed(db, watch=[definition(**AMD)], _hidden=[])
    both = RecordingMMR({'BHP': [definition(**BHP_ASX)], 'STM': [definition(**STM_PARIS)]})
    made = run_cli(both, capsys, 'universe', 'add', 'wacth', 'NOPE', 'BHP', 'STM')
    assert made.count('There was no universe "wacth": it is made now. The others: watch') == 1 and '_hidden' not in made
    assert 'There was no universe' not in run_cli(both, capsys, 'universe', 'add', 'watch', 'BHP', 'STM')
    assert 'There was no universe' not in run_cli(both, capsys, 'universe', 'add', 'nothing', 'NOPE')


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


@pytest.mark.parametrize('sec_type,row', [('FUT', ES_DEC), ('CASH', EURGBP)])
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


def test_add_option_avoids_a_whole_chain_but_accepts_a_catalogued_contract(db, capsys):
    accessor = UniverseAccessor(db, LIBRARY)
    service = Service(accessor, ib=listings(AAPL_PUT))
    args = ('universe', 'add', 'derivs', 'AAPL', '--sectype', 'OPT')
    assert 'whole chain' in run_cli(sdk_for(service), capsys, *args)
    assert not service.ib_requests and not names(db)

    # Programmatic discovery can still request the chain and pick one option.
    option = definition(**AAPL_PUT)
    assert sdk_for(service).resolve('AAPL', sec_type='OPT') == [option]
    assert [c.secType for c in service.ib_requests] == ['OPT']
    accessor.update(Universe('options', [option]))
    assert sdk_for(service).resolve(option.conId, sec_type='OPT') == [option]
    run_cli(sdk_for(service), capsys, *args)
    kept, = stored(db, 'derivs')
    assert kept == option
    assert (kept.secType, kept.multiplier, kept.currency) == ('OPT', option.multiplier, option.currency)
    assert len(service.ib_requests) == 1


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
    assert out == 'Added AIG (conId=61319701, exchange=NYSE) to watch There was no universe "watch": it is made now. The others: downloads, portfolio'
    assert service.ib_requests == []                              # the catalogue answered


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what a catalogue writer may store; BUG-70, handed back by '
                                       'fix unit U23) - `universe add` stores the first of several distinct listings '
                                       'IB returns and reports "Added"')
def test_add_of_a_ticker_with_two_listings_is_refused_naming_both(db, capsys):
    """IB answers `BHP` with two conIds (the ADR and the Sydney listing). Nothing may be stored
    - a stored row answers every later unhinted `buy BHP` - and both listings are named."""
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(BHP_ADR, BHP_ASX))
    out = run_cli(sdk_for(service), capsys, 'universe', 'add', 'watch', 'BHP')
    assert stored_ids(db, 'watch') == [], 'one of two distinct listings was stored without a refusal'
    assert '4721' in out and '4036812' in out


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what a catalogue writer may store; BUG-70, handed back by '
                                       'fix unit U23) - two instruments under one ticker and one currency: `universe '
                                       'add` stores the first and reports "Added"')
def test_add_of_two_instruments_sharing_ticker_and_currency_is_refused(db, capsys):
    """STM in Paris and in Milan, both EUR: a currency hint does not choose between them."""
    service = Service(UniverseAccessor(db, LIBRARY), ib=listings(STM_PARIS, STM_MILAN))
    out = run_cli(sdk_for(service), capsys, 'universe', 'add', 'eu_watch', 'STM', '--currency', 'EUR')
    assert stored_ids(db, 'eu_watch') == []
    assert '1001' in out and '1002' in out


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what a catalogue writer may store; BUG-70, handed back by '
                                       'fix unit U23) - resolve() does not apply the currency hint to a catalogue hit, '
                                       'so `universe add --currency USD` stores the local AUD listing')
def test_add_with_a_currency_hint_never_stores_a_listing_in_another_currency(db, capsys):
    accessor = seed(db, portfolio=[definition(**BHP_ASX)])
    service = Service(accessor, ib=listings(BHP_ADR, BHP_ASX))
    run_cli(sdk_for(service), capsys, 'universe', 'add', 'us_watch', 'BHP', '--currency', 'USD')
    assert all(row.currency == 'USD' for row in stored(db, 'us_watch')), \
        'a non-USD listing was stored for --currency USD'


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what a catalogue writer may store; BUG-70, handed back by '
                                       'fix unit U23) - `universe add --sectype FUT` stores the first of the contract '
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


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what a catalogue writer may store; BUG-70, handed back by '
                                       'fix unit U23) - resolve() completes a bare base currency with USD whatever '
                                       '--currency says, so `universe add fx EUR --sectype CASH --currency GBP` '
                                       'stores EUR.USD')
def test_add_of_a_bare_base_currency_never_stores_a_pair_in_another_quote_currency(db, capsys):
    """Found while the repair of this handler was planned (the triage of BUG-70): on an EMPTY
    catalogue `universe add fx EUR --sectype CASH --currency GBP` stores EUR.USD and says
    `Added`. Stated as the harm: whatever is stored for that request is EUR against GBP."""
    service = Service(UniverseAccessor(db, LIBRARY), ib=idealpro)
    run_cli(sdk_for(service), capsys, 'universe', 'add', 'fx', 'EUR', '--sectype', 'CASH', '--currency', 'GBP')
    assert all(row.currency == 'GBP' for row in stored(db, 'fx')), \
        'a pair in another quote currency was stored for --currency GBP'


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


ONLY_A_CONID_HERE = [AMD, AAPL_PUT, ES_DEC, EURGBP]                # a stock, an option, a future, a pair


@pytest.mark.parametrize('row', ONLY_A_CONID_HERE, ids=[row.get('sec_type', 'STK') for row in ONLY_A_CONID_HERE])
def test_remove_of_a_number_that_is_only_a_conid_in_that_universe_removes_nothing(db, capsys, row):
    """The case the test above is named for and does not run: the number typed is the conId of
    a row the universe holds and the TICKER of none. `universe remove us 4391` where `us` holds
    AMD (conId 4391) and no ticker 4391: a symbol is always a ticker, `us` has no such ticker,
    the answer says so and nothing is removed - not AMD, and not the option, the future or the
    currency pair when it is their conId that is typed. The Tokyo listing whose ticker IS 4391
    is held in another universe and is not what `us` was asked about."""
    rows = [definition(**BHP_ASX), definition(**row), definition(**STM_PARIS)]
    seed(db, us=rows, jp=[definition(**TOKYO_4391)])
    number = str(row['con_id'])
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'us', number)
    assert stored(db, 'us') == rows, f'`universe remove us {number}` removed the row whose conId is {number}'
    assert out == f'Symbol "{number}" not found in us'
    assert stored(db, 'jp') == [definition(**TOKYO_4391)]


def test_remove_of_a_number_does_not_match_a_conid_that_was_imported_as_text(db, capsys, tmp_path):
    """The same for a row `universe import` stored. Its conId is the text `4391` today (BUG-91)
    and an int after a fix; in either form the number typed is that row's conId and not its
    ticker, and removes nothing."""
    (tmp_path / 'symbols.csv').write_text(CSV)
    run_cli(RecordingMMR(), capsys, 'universe', 'import', 'imported', str(tmp_path / 'symbols.csv'))
    before = stored(db, 'imported')
    assert [(row.symbol, str(row.conId)) for row in before] == [('AMD', '4391'), ('BHP', '4036812')]
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'imported', '4391')
    assert stored(db, 'imported') == before and out == 'Symbol "4391" not found in imported'


@pytest.mark.parametrize('text', ['04391', '+4391', '4_391', '4391.0', '４３９１', '439', '391', '43910'])
def test_remove_of_a_text_that_only_spells_a_conid_or_part_of_one_removes_nothing(db, capsys, text):
    """The number typed another way - with a leading zero, a sign, an underscore, a decimal
    point, in full-width digits - is still a text and the ticker of no row; and so are the
    first three of the conId's four digits, its last three, and the four with one more. `us`
    holds AMD (conId 4391) and nothing whose ticker is that text: nothing is removed, and the
    answer says the text was not found."""
    rows = [definition(**BHP_ASX), definition(**AMD), definition(**STM_PARIS)]
    seed(db, us=rows)
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'us', text)
    assert stored(db, 'us') == rows, f'`universe remove us {text}` removed the row whose conId is 4391: {out}'
    assert out == f'Symbol "{text}" not found in us'


@pytest.mark.parametrize('text', ['BH', 'B', 'HP', 'H', 'BHPX', 'XBHP', 'BPH', 'BHQ'])
def test_remove_of_a_text_that_is_only_near_a_stored_ticker_removes_nothing(db, capsys, text):
    """`universe remove watch B` where BHP is the one ticker in `watch` that starts with B:
    nothing goes. A prefix, a suffix, an inner letter, one character more, two swapped or one
    changed is another ticker or none; the answer says the text was not found and every row is
    still there, in its place, here and in the other universe that holds BHP."""
    rows = [definition(**AMD), definition(**BHP_ASX), definition(**STM_PARIS)]
    seed(db, watch=rows, other=[definition(**BHP_ASX)])
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', text)
    assert stored(db, 'watch') == rows, f'`universe remove watch {text}` removed BHP'
    assert out == f'Symbol "{text}" not found in watch'
    assert stored(db, 'other') == [definition(**BHP_ASX)]


@pytest.mark.parametrize('text', ['BRK', 'B', 'GOOG', 'OOGL', 'JPM', 'JPM P', 'JPM PR', 'PRC'])
def test_remove_of_a_first_word_or_of_most_of_a_stored_ticker_removes_nothing(db, capsys, text):
    """`universe remove watch BRK` where BRK B is the one class share in `watch`: nothing goes.
    `BRK` is the first word of the ticker and not the ticker (and where both class shares are
    held it would not even say which). Nor does `GOOG` remove GOOGL - four of its five
    characters, and another listing - or `JPM` the preferred share JPM PRC; nor do five or six
    of that ticker's seven characters, a last word or a last four characters. The answer says
    the text was not found and every row is still there, in its place, here and in the other
    universe that holds two of them."""
    rows = [definition(**AMD), definition(**BRK_B), definition(**GOOGL), definition(**JPM_PRC)]
    seed(db, watch=rows, other=[definition(**BRK_B), definition(**GOOGL)])
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', text)
    assert stored(db, 'watch') == rows, f'`universe remove watch {text}` removed a row: {out}'
    assert out == f'Symbol "{text}" not found in watch'
    assert stored(db, 'other') == [definition(**BRK_B), definition(**GOOGL)]


@pytest.mark.parametrize('text', ['SMART', 'NASDAQ', 'USD', 'STK', 'ASX', 'AUD', 'ADVANCED MICRO DEVICES', 'watch'])
def test_remove_of_a_text_that_is_another_field_of_a_row_removes_nothing(db, capsys, text):
    """A row goes by its ticker and by nothing else it carries. `watch` holds AMD - routed
    through SMART, listed on NASDAQ, in USD, a stock, named `ADVANCED MICRO DEVICES` - and the
    Sydney listing of BHP. Typing a row's route, its listing venue, its currency, its security
    type, its long name or the name of the universe removes nothing and says "not found"."""
    rows = [definition(**dict(AMD, long_name='ADVANCED MICRO DEVICES')), definition(**BHP_ASX)]
    seed(db, watch=rows)
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', text)
    assert stored(db, 'watch') == rows, f'`universe remove watch {text}` removed a row that only carries it: {out}'
    assert out == f'Symbol "{text}" not found in watch'


def test_remove_of_the_first_word_of_two_class_shares_removes_neither(db, capsys):
    """BRK A and BRK B are both held. `universe remove watch BRK` removes neither - not the
    first, not both - and says `BRK` was not found; `universe remove watch "BRK B"` then
    removes the class B share and leaves the class A share."""
    rows = [definition(**BRK_A), definition(**AMD), definition(**BRK_B)]
    seed(db, watch=rows)
    assert run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', 'BRK') == 'Symbol "BRK" not found in watch'
    assert stored(db, 'watch') == rows
    assert run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', 'BRK B') == 'Removed BRK B from watch'
    assert stored(db, 'watch') == [definition(**BRK_A), definition(**AMD)]


@pytest.mark.parametrize('held', [(GOOG, GOOGL, JPM, JPM_PRC), (GOOGL, GOOG, JPM_PRC, JPM)],
                         ids=['the shorter stored first', 'the longer stored first'])
@pytest.mark.parametrize('removed', [('GOOG', 'JPM'), ('GOOGL', 'JPM PRC')], ids=['the shorter', 'the longer'])
def test_remove_of_one_of_two_tickers_that_start_alike_leaves_the_other(db, capsys, held, removed):
    """GOOG beside GOOGL, and the common stock JPM beside the preferred share JPM PRC, stored
    in either order. `universe remove watch GOOG` takes out GOOG and leaves GOOGL, which starts
    with it; `remove watch GOOGL` takes out GOOGL and leaves GOOG; `remove watch JPM` leaves
    the preferred share, whose first word it is, and `remove watch "JPM PRC"` the common stock.
    Each command removes the one row whose WHOLE ticker was typed, and says so."""
    rows = [definition(**AMD)] + [definition(**spec) for spec in held]
    seed(db, watch=rows)
    for ticker in removed:
        out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', ticker)
        rows = [row for row in rows if row.symbol != ticker]
        assert stored(db, 'watch') == rows, f'`universe remove watch {ticker}`: {out}'
        assert out == f'Removed {ticker} from watch'
    assert len(rows) == 3


# The first word over again, with a DOT where the space is. `universe remove` compares the whole text
# typed, the dot and all: unlike the catalogue's lookup it has no `TICKER.EXCHANGE` reading.

@pytest.mark.parametrize('text', ['BA', 'BT', 'RCI', 'A', 'B', 'BT.', '.A', 'RCI.', 'CI.B'])
def test_remove_of_the_text_before_or_after_the_dot_of_a_stored_ticker_removes_nothing(db, capsys, text):
    """`universe remove watch BA` where `watch` holds `BA.` - BAE Systems - and no Boeing: nothing
    goes. `BA` is the text before the dot of the ticker and not the ticker; it is another
    company's. Nor does `BT` remove BT Group's `BT.A` or `RCI` the class B share `RCI.B`; nor
    does the text after the dot, the text up to and including it, or the dot and what follows.
    The answer says the text was not found and every row is still there, in its place, here and
    in the other universe that holds two of them."""
    rows = [definition(**AMD)] + [definition(**spec) for spec in DOTTED]
    seed(db, watch=rows, other=[definition(**BAE_SYSTEMS), definition(**ROGERS_B)])
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', text)
    assert stored(db, 'watch') == rows, f'`universe remove watch {text}` removed a row: {out}'
    assert out == f'Symbol "{text}" not found in watch'
    assert stored(db, 'other') == [definition(**BAE_SYSTEMS), definition(**ROGERS_B)]


@pytest.mark.parametrize('held', [(BOEING, BAE_SYSTEMS, ROGERS_NYSE, ROGERS_B),
                                  (BAE_SYSTEMS, BOEING, ROGERS_B, ROGERS_NYSE)],
                         ids=['the dot-free stored first', 'the dotted stored first'])
@pytest.mark.parametrize('removed', [('BA', 'RCI'), ('BA.', 'RCI.B')], ids=['the dot-free', 'the dotted'])
def test_remove_of_a_ticker_or_of_the_same_text_with_a_dot_leaves_the_other(db, capsys, held, removed):
    """Boeing's `BA` beside BAE Systems' `BA.`, and Rogers' New York `RCI` beside its class B
    share `RCI.B`, stored in either order. `universe remove watch BA` takes out Boeing and leaves
    `BA.`; `remove watch BA.` takes out BAE Systems and leaves `BA`; and the same for `RCI` and
    `RCI.B`. Each command removes the one row whose WHOLE ticker was typed, and says so."""
    rows = [definition(**AMD)] + [definition(**spec) for spec in held]
    seed(db, watch=rows)
    for ticker in removed:
        out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', ticker)
        rows = [row for row in rows if row.symbol != ticker]
        assert stored(db, 'watch') == rows, f'`universe remove watch {ticker}`: {out}'
        assert out == f'Removed {ticker} from watch'
    assert len(rows) == 3


@pytest.mark.parametrize('held,text', [(BOEING, 'BA.'), (ROGERS_NYSE, 'RCI.B'), (ROGERS_NYSE, 'RCI.'),
                                       (BOEING, 'BA.LSE'), (BCE, 'BCE.PR.A'), (BCE, 'BCE.PR'), (BCE, 'BCE.'),
                                       (BCE, 'BCE.PR.'), (BCE, 'BCE.TSE')],
                         ids=['BA. where BA is held', 'RCI.B where RCI is held', 'RCI. where RCI is held',
                              'BA.LSE where BA is held', 'BCE.PR.A where BCE is held', 'BCE.PR where BCE is held',
                              'BCE. where BCE is held', 'BCE.PR. where BCE is held', 'BCE.TSE where BCE is held'])
def test_remove_of_a_text_with_a_dot_does_not_remove_the_ticker_before_the_dot(db, capsys, held, text):
    """The other way round. `watch` holds Boeing's `BA` and no BAE Systems: `universe remove watch
    BA.` removes nothing and says `BA.` was not found - a held ticker is not the text without ITS
    dot. Nor does `RCI.B` or `RCI.` remove a held `RCI`, and `BA.LSE` - BAE Systems in the
    catalogue's `TICKER.EXCHANGE` notation - does not remove Boeing, which is not listed in
    London. Nor does a text with TWO dots remove the ticker before its first: `BCE.PR.A`, a
    preferred share, does not remove a held `BCE`, and neither do `BCE.PR`, `BCE.`, `BCE.PR.` or
    `BCE.TSE`."""
    rows = [definition(**AMD), definition(**held), definition(**STM_PARIS)]
    seed(db, watch=rows)
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', text)
    assert stored(db, 'watch') == rows, f'`universe remove watch {text}` removed {held["symbol"]}: {out}'
    assert out == f'Symbol "{text}" not found in watch'


# ... and for a ticker with a dot of ANY size. `BA.`, `BT.A` and `RCI.B` have at most three characters before
# the dot, one after it, and one dot; `MAERSK.B` has six before it, `ALIV.SDB` three after it, `BCE.PR.A` two dots.

PARTS_OF_THE_LONGER_DOTTED = ['MAERSK', 'ALIV', 'BCE', 'BCE.PR', 'PR', 'PR.A', 'B', 'SDB', 'A', 'MAERSK.', 'ALIV.SD',
                              'BCE.PR.', '.PR.A', 'AERSK.B']


@pytest.mark.parametrize('text', PARTS_OF_THE_LONGER_DOTTED)
def test_remove_of_the_text_before_a_dot_of_a_longer_stored_ticker_removes_nothing(db, capsys, text):
    """`universe remove watch MAERSK` where `watch` holds `MAERSK.B`: nothing goes - six characters before a
    dot are not the ticker any more than two are. Nor does `ALIV` remove `ALIV.SDB`, which has three characters
    after its dot, or `BCE` the preferred share `BCE.PR.A`, which has two dots; nor does the text before its
    LAST dot (`BCE.PR`), the piece between its dots, what follows a dot, or a text that keeps a dot at one
    end. The answer says the text was not found and every row is still there, in its place, here and in the
    other universe that holds two of them."""
    rows = [definition(**AMD)] + [definition(**spec) for spec in LONGER_DOTTED]
    seed(db, watch=rows, other=[definition(**MAERSK_B), definition(**BCE_PR_A)])
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', text)
    assert stored(db, 'watch') == rows, f'`universe remove watch {text}` removed a row: {out}'
    assert out == f'Symbol "{text}" not found in watch'
    assert stored(db, 'other') == [definition(**MAERSK_B), definition(**BCE_PR_A)]


def test_the_texts_removed_beside_the_longer_dotted_tickers_are_the_pieces_their_dots_cut_them_into():
    """The parameters of the test above are a list of texts, so what it can type is pinned: the text before
    the first dot of each of the three tickers, the text before the last dot of the one with two, and every
    other piece their dots cut them into - each a proper part of one of the three."""
    typed = set(PARTS_OF_THE_LONGER_DOTTED)
    assert len(typed) == len(PARTS_OF_THE_LONGER_DOTTED) == 14
    assert typed <= {part for spec in LONGER_DOTTED for part in near_parts(spec['symbol'])}
    for spec in LONGER_DOTTED:
        assert set(dot_pieces(spec['symbol'])) <= typed, spec['symbol']
    assert {stem for spec in LONGER_DOTTED for stem in stems(spec['symbol'])} == {'MAERSK', 'ALIV', 'BCE', 'BCE.PR'}
    assert [before_the_dot(spec['symbol']) for spec in LONGER_DOTTED] == ['MAERSK', 'ALIV', 'BCE']
    assert [after_the_dot(spec['symbol']) for spec in LONGER_DOTTED] == ['B', 'SDB', 'A']


@pytest.mark.parametrize('held', [(BCE, BCE_PR_A), (BCE_PR_A, BCE)],
                         ids=['the dot-free stored first', 'the one with two dots stored first'])
@pytest.mark.parametrize('removed', ['BCE', 'BCE.PR.A'])
def test_remove_of_a_ticker_or_of_a_longer_text_with_dots_that_starts_with_it_leaves_the_other(db, capsys, held,
                                                                                              removed):
    """`BCE` beside its preferred share `BCE.PR.A`, stored in either order: `universe remove watch BCE` takes
    out the common stock and leaves the preferred share, whose ticker starts with it; `remove watch BCE.PR.A`
    takes out the preferred share and leaves `BCE`. And `remove watch BCE.PR` - the text before the last dot -
    removes neither, before and after."""
    rows = [definition(**AMD)] + [definition(**spec) for spec in held] + [definition(**STM_PARIS)]
    seed(db, watch=rows)
    assert run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', 'BCE.PR') == (
        'Symbol "BCE.PR" not found in watch')
    assert stored(db, 'watch') == rows
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', removed)
    kept = [row for row in rows if row.symbol != removed]
    assert stored(db, 'watch') == kept and len(kept) == 3, f'`universe remove watch {removed}`: {out}'
    assert out == f'Removed {removed} from watch'
    assert run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', 'BCE.PR') == (
        'Symbol "BCE.PR" not found in watch')
    assert stored(db, 'watch') == kept


def test_for_every_dotted_ticker_of_any_size_remove_of_any_part_of_it_removes_nothing(db, capsys, monkeypatch):
    """Nothing drawn, and past three characters before the dot, one after it and one dot: `MAERSK.B`,
    `ALIV.SDB`, `BCE.PR.A` and the 41 constructed tickers of ``DOTTED_TICKERS`` - a root of every length from
    one character to fifteen, every number of characters after the dot from none to fourteen, two dots and
    three; none longer than sixteen characters. Each is held between two bystanders, and `universe remove
    watch PART` for EVERY proper part of it removes nothing and says the part was not found: not the text
    before the first dot, whatever its length, and not the text before the second or the third. The whole
    ticker, typed last, removes its own row and no other.

    And the other way round, for every beginning of the ticker that ends before one of its dots: where the
    row held has THAT text as its ticker, `universe remove` of the dotted ticker removes nothing and says it
    was not found. And where BOTH are held, in either order, each command removes the one row whose whole
    ticker was typed and leaves the other: removing `ABCDEF` does not take `ABCDEF.G` with it, whatever the
    length. (The store is in memory, as in the sweeps below; every command goes through the real parser and
    dispatch.) The test counts what it typed."""
    holder = {}
    monkeypatch.setattr(universe_module, 'DuckDBObjectStore', lambda db_path: holder['store'])
    parser = mmr_cli.build_parser()
    before, after = definition(**AIG_SMART), definition(**STM_PARIS)
    typed, roots_typed = collections.Counter(), set()
    for spec in list(LONGER_DOTTED) + dotted_pool():
        about, ticker = definition(**spec), spec['symbol']
        rows = [before, about, after]
        for part in near_parts(ticker):
            holder['store'] = store = MemoryStore({'watch': rows})
            out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', part, parser=parser)
            assert store.rows('watch') == rows, f'`universe remove watch {part}` beside {ticker!r}: {out}'
            assert out == f'Symbol "{part}" not found in watch'
            typed['a part'] += 1
            typed['before a dot'] += part in stems(ticker)
            for kind in kinds_of_dotted_part(part, ticker):
                typed[kind] += 1
        roots_typed.add(len(before_the_dot(ticker)))
        holder['store'] = store = MemoryStore({'watch': rows})
        out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', ticker, parser=parser)
        assert store.rows('watch') == [before, after] and out == f'Removed {ticker} from watch'
        for stem in stems(ticker):
            only_the_stem = [before, definition(**dict(spec, symbol=stem)), after]
            holder['store'] = store = MemoryStore({'watch': only_the_stem})
            out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', ticker, parser=parser)
            assert store.rows('watch') == only_the_stem, (
                f'`universe remove watch {ticker}` where only {stem!r} is held: {out}')
            assert out == f'Symbol "{ticker}" not found in watch'
            typed['only the text before a dot held'] += 1
            # ... and BOTH held, in either order: each command removes the one row whose whole ticker was typed
            stem_row = definition(**dict(spec, symbol=stem, con_id=spec['con_id'] + 3))
            for both in ([before, stem_row, about, after], [before, about, stem_row, after]):
                for text, goes in ((stem, stem_row), (ticker, about)):
                    holder['store'] = store = MemoryStore({'watch': both})
                    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', text, parser=parser)
                    assert store.rows('watch') == [row for row in both if row != goes], (
                        f'`universe remove watch {text}` where {stem!r} and {ticker!r} are both held: {out}')
                    assert out == f'Removed {text} from watch'
                    typed['both held'] += 1
    assert typed['both held'] == 4 * (4 + 51), typed
    assert roots_typed == set(range(1, 16)), sorted(roots_typed)                    # one character ... fifteen
    assert typed['a part'] == 104 + 2908 and typed['before a dot'] == 4 + 51, typed
    assert (typed[LONG_ROOT], typed[LONG_CLASS]) == (1 + 18, 1 + 16), typed
    assert typed[BEFORE_FIRST_OF_TWO] == typed[BEFORE_LAST_OF_TWO] == 1 + 6, typed
    assert typed['only the text before a dot held'] == 4 + 51, typed


def test_for_every_ticker_with_a_dot_remove_of_any_part_of_it_removes_nothing(db, capsys, monkeypatch):
    """Nothing drawn: `BA.`, `BT.A` and `RCI.B` - each held between two bystanders, and all three
    together - and `universe remove watch PART` for EVERY proper part of each. No row goes, the
    answer says the part was not found, and the rows are in their places. The whole ticker,
    typed last, removes its own row and no other. (The store is in memory, as in the sweep of
    the pool below; every command goes through the real parser and dispatch.)"""
    holder = {}
    monkeypatch.setattr(universe_module, 'DuckDBObjectStore', lambda db_path: holder['store'])
    parser = mmr_cli.build_parser()
    before, after = definition(**AIG_SMART), definition(**STM_PARIS)
    typed = collections.Counter()
    for held in [[spec] for spec in DOTTED] + [list(DOTTED)]:
        rows = [before] + [definition(**spec) for spec in held] + [after]
        for spec in held:
            ticker = spec['symbol']
            for part in near_parts(ticker):
                holder['store'] = store = MemoryStore({'watch': rows})
                out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', part, parser=parser)
                assert store.rows('watch') == rows, f'`universe remove watch {part}` beside {ticker!r}: {out}'
                assert out == f'Symbol "{part}" not found in watch'
                typed['a part'] += 1
                typed['before the dot'] += part == before_the_dot(ticker)
                typed['after the dot'] += part == after_the_dot(ticker)
            holder['store'] = store = MemoryStore({'watch': rows})
            out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', ticker, parser=parser)
            assert store.rows('watch') == [row for row in rows if row.symbol != ticker]
            assert out == f'Removed {ticker} from watch'
    assert (typed['a part'], typed['before the dot'], typed['after the dot']) == (2 * 28, 2 * 3, 2 * 2), typed


def test_for_every_ticker_with_another_mark_remove_of_any_part_of_it_removes_nothing(db, capsys, monkeypatch):
    """Nothing gives any OTHER mark a meaning either. The ten constructed tickers with a hyphen, an
    ampersand, a slash, a plus sign or an underscore in them - the mark inside (`BF-B`, as other
    sources write IB's `BF B`) and the mark at the end (`BF-`) - each held between two
    bystanders: `universe remove watch PART` for every proper part that can be typed removes
    nothing and says the part was not found; the whole ticker removes its own row. (A text that
    starts with a hyphen is an option to the parser, never a symbol: `-` and `-B` are not typed.)
    Nothing is drawn."""
    holder = {}
    monkeypatch.setattr(universe_module, 'DuckDBObjectStore', lambda db_path: holder['store'])
    parser = mmr_cli.build_parser()
    before, after = definition(**AIG_SMART), definition(**STM_PARIS)
    typed = collections.Counter()
    for spec in marked_pool():
        about, ticker = definition(**spec), spec['symbol']
        rows = [before, about, after]
        for part in [part for part in near_parts(ticker) if not part.startswith('-')]:
            holder['store'] = store = MemoryStore({'watch': rows})
            out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', part, parser=parser)
            assert store.rows('watch') == rows, f'`universe remove watch {part}` beside {ticker!r}: {out}'
            assert out == f'Symbol "{part}" not found in watch'
            typed['a part'] += 1
            typed['before the mark'] += part == 'BF'
        holder['store'] = store = MemoryStore({'watch': rows})
        out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', ticker, parser=parser)
        assert store.rows('watch') == [before, after] and out == f'Removed {ticker} from watch'
    assert typed['before the mark'] == len(MARKED_TICKERS) == 10 and typed['a part'] == 65 - 3, typed


# One character past the pool's seven, and on to sixteen.

@pytest.mark.parametrize('text', ['SCHW PR', 'CHW PRD', 'SCHW P', 'SCHW', 'PRD', 'SCHW PRJ', 'SCHW PRDX'])
def test_remove_of_seven_of_the_eight_characters_of_a_stored_ticker_removes_nothing(db, capsys, text):
    """`universe remove watch "SCHW PR"` where `watch` holds the preferred share `SCHW PRD`: seven
    of the ticker's eight characters are not the ticker, and nothing goes. Nor do its last seven,
    six of them, its first word (the common stock, which is not held), its last word, the other
    series `SCHW PRJ` - one character away - or the eight and one more. The answer says the text
    was not found and every row is still there, in its place."""
    rows = [definition(**AMD), definition(**SCHW_PRD), definition(**STM_PARIS)]
    seed(db, watch=rows)
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', text)
    assert stored(db, 'watch') == rows, f'`universe remove watch {text}` removed SCHW PRD: {out}'
    assert out == f'Symbol "{text}" not found in watch'


@pytest.mark.parametrize('held', [(SCHW, SCHW_PRD, SCHW_PRJ), (SCHW_PRJ, SCHW_PRD, SCHW)],
                         ids=['the common stock stored first', 'the preferred shares stored first'])
@pytest.mark.parametrize('removed', ['SCHW', 'SCHW PRD', 'SCHW PRJ'])
def test_remove_of_one_of_three_tickers_that_start_alike_for_seven_characters_leaves_the_others(db, capsys, held,
                                                                                               removed):
    """The common stock `SCHW` and the two series `SCHW PRD` and `SCHW PRJ`, held in either order:
    each `universe remove` takes out the one row whose WHOLE ticker was typed - not the ticker it
    is the first word of, and not the series that differs in its eighth character."""
    rows = [definition(**AMD)] + [definition(**spec) for spec in held]
    seed(db, watch=rows)
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', removed)
    assert stored(db, 'watch') == [row for row in rows if row.symbol != removed], (
        f'`universe remove watch {removed}`: {out}')
    assert out == f'Removed {removed} from watch'


@pytest.mark.parametrize('order', ['BHP BH HP', 'BH HP BHP', 'HP BHP BH'])
def test_remove_of_a_ticker_leaves_the_tickers_it_is_part_of(db, capsys, order):
    """BH (Biglari Holdings), BHP and HP (Helmerich & Payne) held side by side, in three orders.
    `universe remove watch BH` takes out BH - the row whose ticker is the WHOLE text - and
    leaves BHP, which starts with it, wherever each is stored; then `remove watch HP` takes out
    HP and leaves BHP, which ends with it."""
    by_ticker = {'BHP': definition(**BHP_ASX), 'BH': definition(**BH), 'HP': definition(**HP)}
    rows = [definition(**AMD)] + [by_ticker[ticker] for ticker in order.split()]
    seed(db, watch=rows)
    out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', 'BH')
    assert stored(db, 'watch') == [row for row in rows if row.symbol != 'BH']
    assert out.startswith('Removed BH ') and out.endswith('from watch')
    run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', 'HP')
    assert stored(db, 'watch') == [row for row in rows if row.symbol not in ('BH', 'HP')]


def test_today_remove_compares_the_ticker_as_written(db, capsys):
    """TODAY, pinned by name: `universe remove watch bhp` removes nothing - the handler looks
    for the text as typed. Another case of the SAME ticker names no other instrument, so
    reading it as BHP is a convenience the owner may add; revise this pin then."""
    rows = [definition(**AMD), definition(**BHP_ASX)]
    seed(db, watch=rows)
    for text in ('bhp', 'Bhp', 'bHP'):
        assert run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', text) == (
            f'Symbol "{text}" not found in watch')
    assert stored(db, 'watch') == rows


def test_for_all_universes_remove_takes_out_only_what_the_whole_text_names(db, capsys, monkeypatch):
    """`universe remove NAME TEXT` for ALL universes of stocks whose tickers and conIds are
    parts of one another. On each, about one held row (one whose ticker is part of another
    held ticker, whenever there is one), five commands on five copies of the universe: its
    ticker; a part of its ticker; its ticker one keystroke away (a character more, one changed,
    two swapped, one dropped); the digits of its conId; and anything else (a ticker of the
    pool, digits near its conId, another field of the row).

      - Whatever is removed is named by the WHOLE text: every row that goes has the conId of a
        row whose ticker is the text.
      - At most one instrument goes, the rows kept are in their places, and the other universe
        - which holds every instrument drawn - is as it was.
      - A text that is the ticker of no row removes nothing and the answer says it was not
        found, whatever it is near and whether or not it is some row's conId.
      - A text that is the ticker of exactly one instrument removes it and says so.

    And one more command for EVERY proper part of EVERY held ticker, each on a copy of the
    universe: which parts are typed is not a draw. (How often one of them was the first word
    of a held ticker, or four or more characters one starts with, is reported as a Hypothesis
    event and not asserted: with thirty universes a run without one is rare and possible.
    That every such part of the pool is typed in every run is the sweep's statement, below.)

    Holds today and after a fix of BUG-97 (two listings under one ticker: refuse, or say which
    went). The handler and its accessor are production's; the store is in memory here
    (``MemoryStore``) - the examples above write a DuckDB file. The test counts what it typed
    and fails unless most commands of each near shape named no row, and most whole tickers
    removed their instrument."""
    holder = {}
    monkeypatch.setattr(universe_module, 'DuckDBObjectStore', lambda db_path: holder['store'])
    examples, typed = 30, collections.Counter()
    parser = mmr_cli.build_parser()                                # for the commands of EVERY_PART only

    @settings(max_examples=examples, deadline=None)
    @given(data=st.data())
    def check(data):
        specs = data.draw(near_instruments(sec_types=('STK',)))
        rows = [definition(**spec) for spec in data.draw(st.lists(st.sampled_from(specs), min_size=1, max_size=5))]
        bystanders = [definition(**spec) for spec in specs]
        inside_another = [row for row in rows
                          if any(row.symbol != other.symbol and row.symbol in other.symbol for other in rows)]
        about = data.draw(st.sampled_from(inside_another or rows))     # a ticker held beside one it is part of
        held = [(row.conId, row.symbol) for row in rows]
        commands = {
            'its ticker': about.symbol,
            'a part of its ticker': data.draw(st.sampled_from(near_parts(about.symbol) or near_changes(about.symbol))),
            'its ticker one keystroke away': data.draw(st.sampled_from(near_changes(about.symbol))),
            'the digits of its conId': str(about.conId),
            'anything else': data.draw(st.one_of(st.sampled_from(NEAR_TICKERS),
                                                 st.sampled_from(near_texts(str(about.conId))),
                                                 st.sampled_from((about.exchange, about.currency)))),
        }
        part_commands = [(EVERY_PART, part) for part in dict.fromkeys(
            part for row in rows for part in near_parts(row.symbol))]
        for shape, text in list(commands.items()) + part_commands:
            holder['store'] = store = MemoryStore({'watch': rows, 'other': bystanders})
            out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', text,
                          parser=parser if shape == EVERY_PART else None)

            kept = store.rows('watch')
            named = {row.conId for row in rows if row.symbol == text}
            gone = {row.conId for row in rows} - {row.conId for row in kept}
            assert gone <= named, f'`universe remove watch {text}` on {held} removed conId {sorted(gone)}'
            assert len(gone) <= 1 and kept == [row for row in rows if row.conId not in gone], (text, held, kept)
            assert store.rows('other') == bystanders
            if not named:
                assert out == f'Symbol "{text}" not found in watch', (text, held)
            elif len(named) == 1:
                assert gone == named and out.startswith(f'Removed {text}') and out.endswith('from watch'), (out, held)

            outcome = 'removed' if gone else 'the ticker of no row' if not named else 'two listings, nothing removed'
            typed[(shape, outcome)] += 1
            event(f'{shape}: {outcome}')
            for kind in kinds_of_part(text, {row.symbol for row in rows}) if shape == EVERY_PART else ():
                event(kind)

    check()
    assert typed[('its ticker', 'removed')] >= examples // 2, typed
    for shape in ('a part of its ticker', 'its ticker one keystroke away', 'the digits of its conId'):
        assert typed[(shape, 'the ticker of no row')] >= examples // 2, (
            f'{shape}: {typed[(shape, "the ticker of no row")]} of {examples}')
    assert typed[(EVERY_PART, 'the ticker of no row')] >= examples // 3, typed


def test_for_every_ticker_of_the_pool_remove_of_any_part_of_it_removes_nothing(db, capsys, monkeypatch):
    """Nothing drawn: for EVERY ticker of the pool the property above draws from - held between
    two bystanders, with no other ticker of the pool - `universe remove watch PART` for EVERY
    proper part of it. No row goes, the answer says the part was not found, and the rows are in
    their places: `BRK` does not remove BRK B, `GOOG` does not remove GOOGL, `JPM`, `JPM P` and
    `JPM PR` do not remove JPM PRC - in every run, whatever the seed. The whole ticker, typed
    last, removes its row and leaves the bystanders.

    The handler and its accessor are production's and every command goes through the real
    parser and dispatch; the store is in memory (``MemoryStore``), as in the property."""
    holder = {}
    monkeypatch.setattr(universe_module, 'DuckDBObjectStore', lambda db_path: holder['store'])
    parser = mmr_cli.build_parser()
    before, after = definition(**AIG_SMART), definition(**STM_PARIS)
    typed = collections.Counter()
    for spec in near_pool():
        about = definition(**spec)
        rows = [before, about, after]
        for part in near_parts(about.symbol):
            holder['store'] = store = MemoryStore({'watch': rows})
            out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', part, parser=parser)
            assert store.rows('watch') == rows, f'`universe remove watch {part}` beside {about.symbol!r}: {out}'
            assert out == f'Symbol "{part}" not found in watch'
            typed['a part'] += 1
            typed['a first word'] += part == first_word(about.symbol)
            typed['four or more characters it starts with'] += part in proper_prefixes(about.symbol, at_least=4)
        holder['store'] = store = MemoryStore({'watch': rows})
        out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', about.symbol, parser=parser)
        assert store.rows('watch') == [before, after] and out == f'Removed {about.symbol} from watch'
    assert typed['a part'] >= 100 and typed['a first word'] >= 3, typed
    assert typed['four or more characters it starts with'] >= 3, typed


def test_for_every_long_ticker_remove_of_anything_near_it_removes_nothing(db, capsys, monkeypatch):
    """Nothing drawn, and past the pool's seven characters: for EVERY ticker of ``LONG_TICKERS`` -
    one of every length from eight characters to sixteen, each held between two bystanders with
    no other ticker of the pool - `universe remove watch TEXT` for EVERY text near it: each
    proper part, and each one-keystroke change. No row goes, the answer says the text was not
    found, and the rows are in their places: seven of the eight characters of `SCHW PRD` do not
    remove it, fifteen of sixteen do not remove the sixteen-character ticker, and neither do its
    last fifteen or the sixteen and one more. The whole ticker, typed last, removes its row and
    leaves the bystanders. A proper prefix of every length from seven characters to fifteen is
    among the texts typed, and that is asserted.

    Then all the long tickers held together: each cut is the beginning of the longer cuts, and
    `universe remove` of one takes out that one row and leaves the tickers that start with it."""
    holder = {}
    monkeypatch.setattr(universe_module, 'DuckDBObjectStore', lambda db_path: holder['store'])
    parser = mmr_cli.build_parser()
    before, after = definition(**AIG_SMART), definition(**STM_PARIS)
    typed, prefixes_typed = collections.Counter(), set()
    for spec in long_pool():
        about = definition(**spec)
        rows = [before, about, after]
        for text in near_texts(about.symbol):
            holder['store'] = store = MemoryStore({'watch': rows})
            out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', text, parser=parser)
            assert store.rows('watch') == rows, f'`universe remove watch {text}` beside {about.symbol!r}: {out}'
            assert out == f'Symbol "{text}" not found in watch'
            typed['near'] += 1
            if text in proper_prefixes(about.symbol):
                prefixes_typed.add(len(text))
        holder['store'] = store = MemoryStore({'watch': rows})
        out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', about.symbol, parser=parser)
        assert store.rows('watch') == [before, after] and out == f'Removed {about.symbol} from watch'
    assert typed['near'] >= 3000, typed
    assert prefixes_typed >= set(range(7, MAX_TICKER)), sorted(prefixes_typed)       # seven characters ... fifteen

    together = [before] + [definition(**spec) for spec in long_pool()] + [after]
    for ticker in LONG_TICKERS:
        holder['store'] = store = MemoryStore({'watch': together})
        out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', ticker, parser=parser)
        assert store.rows('watch') == [row for row in together if row.symbol != ticker], (
            f'`universe remove watch {ticker}` with the whole long pool held: {out}')
        assert out == f'Removed {ticker} from watch'


def test_for_all_tickers_of_up_to_sixteen_characters_remove_of_any_part_removes_nothing(db, capsys, monkeypatch):
    """`universe remove` for ALL texts of sixteen characters written as IB writes a ticker
    (``sixteen_characters``) and EVERY ticker such a text gives when it is cut short, each held
    between two bystanders: `universe remove watch PART` for every proper part removes nothing
    and says the part was not found; the whole ticker, typed last, removes its row and leaves
    the bystanders. (The bystanders' tickers hold a dot, which no generated ticker does: no
    part can be one of them.)

    How long a generated ticker is, is not a draw: every example holds the text written as ONE
    word (its spaces filled in) cut to every length from two characters to sixteen, and the
    text itself in its words. The test counts the tickers it held by their length and fails
    unless each length from two to sixteen was held once per example at least. The handler and
    its accessor are production's and every command goes through the real parser and dispatch;
    the store is in memory (``MemoryStore``)."""
    holder = {}
    monkeypatch.setattr(universe_module, 'DuckDBObjectStore', lambda db_path: holder['store'])
    parser = mmr_cli.build_parser()
    before, after = definition(**BAE_SYSTEMS), definition(**ROGERS_B)
    examples, held_lengths = 10, collections.Counter()

    @settings(max_examples=examples, deadline=None)
    @given(text=sixteen_characters())
    def check(text):
        for ticker in dict.fromkeys(cuts(text.replace(' ', '0'), at_least=2) + [text]):
            about = definition(418893644 + len(ticker), ticker, 'SMART', 'NYSE', 'USD', valid='SMART,NYSE')
            rows = [before, about, after]
            for part in near_parts(ticker):
                holder['store'] = store = MemoryStore({'watch': rows})
                out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', part, parser=parser)
                assert store.rows('watch') == rows, (
                    f'`universe remove watch {part}`, {len(part)} of the {len(ticker)} characters of the held '
                    f'{ticker!r}: {out}')
                assert out == f'Symbol "{part}" not found in watch'
            holder['store'] = store = MemoryStore({'watch': rows})
            out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', ticker, parser=parser)
            assert store.rows('watch') == [before, after] and out == f'Removed {ticker} from watch'
            if ' ' not in ticker:
                held_lengths[len(ticker)] += 1
            event(f'a ticker of {ticker.count(" ") + 1} word(s)')

    check()
    for size in range(2, MAX_TICKER + 1):
        assert held_lengths[size] >= examples, f'a one-word ticker of {size} characters: {held_lengths}'


def test_for_all_tickers_with_a_dot_remove_of_any_part_removes_nothing(db, capsys, monkeypatch):
    """`universe remove` for ALL tickers of SEVEN dotted shapes (``dotted_tickers``) - a root of one to
    four letters with a dot after it, and the same root with a class after the dot: the two shapes
    this property once drew and no other, when a handler that removed the row whose ticker before
    its dot was the text typed, from FIVE characters on, passed it; and a root of five to thirteen
    letters with a dot after it and with a class (`MAERSK.B`), three to eleven characters after
    the dot (`ALIV.SDB`), both long, and two dots (`BCE.PR.A`) - each held between two
    bystanders: every proper part typed removes nothing and says it was not found (or removes
    the bystander whose whole ticker it happens to be); the whole ticker removes its own row.
    All seven shapes in every example.

    And the other way round, for every ticker drawn: where the row held has the text before one
    of its dots as its ticker, `universe remove` of the dotted ticker removes nothing.

    The test counts, and asserts for EVERY example: a text of five or more characters before the
    dot (three times), the text before the dot of a ticker with three or more characters after it
    (twice), and the text before the first and before the last dot of the ticker with two. No
    drawn ticker is longer than sixteen characters; every length is the sweep above."""
    holder = {}
    monkeypatch.setattr(universe_module, 'DuckDBObjectStore', lambda db_path: holder['store'])
    parser = mmr_cli.build_parser()
    before, after = definition(**AIG_SMART), definition(**STM_PARIS)
    examples, typed = 40, collections.Counter()

    @settings(max_examples=examples, deadline=None)
    @given(tickers=dotted_tickers())
    def check(tickers):
        assert len(tickers) == 7 and max(len(ticker) for ticker in tickers) <= MAX_TICKER
        assert collections.Counter(kind for ticker in tickers for part in near_parts(ticker)
                                   for kind in kinds_of_dotted_part(part, ticker)) == KINDS_IN_EVERY_DRAW, (
            f'not the seven shapes: {tickers}')                    # ... in THIS example
        for index, ticker in enumerate(tickers):
            about = definition(46681391 + index, ticker, 'LSE', 'LSE', 'GBP', valid='LSE,SMART')
            rows = [before, about, after]
            for part in near_parts(ticker) + [ticker]:
                holder['store'] = store = MemoryStore({'watch': rows})
                out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', part, parser=parser)
                named = [row for row in rows if row.symbol == part][:1]
                gone = {found.conId for found in named}
                assert store.rows('watch') == [row for row in rows if row.conId not in gone], (
                    f'`universe remove watch {part}` beside the held {ticker!r}: {out}')
                assert out == (f'Removed {part} from watch' if named else f'Symbol "{part}" not found in watch')
                assert (about in named) == (part == ticker)
                typed['before the dot'] += part == before_the_dot(ticker)
                for kind in kinds_of_dotted_part(part, ticker):
                    typed[kind] += 1
            for stem in stems(ticker):
                stem_row = definition(46681391 + index, stem, 'LSE', 'LSE', 'GBP', valid='LSE,SMART')
                only_the_stem = [before, stem_row, after]
                holder['store'] = store = MemoryStore({'watch': only_the_stem})
                out = run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', ticker, parser=parser)
                assert store.rows('watch') == only_the_stem, (
                    f'`universe remove watch {ticker}` where only {stem!r} is held: {out}')
                assert out == f'Symbol "{ticker}" not found in watch'
                typed['only the text before a dot held'] += 1

    check()
    assert typed['before the dot'] >= 2 * examples, typed
    assert typed['before the dot'] >= 7 * examples, typed                        # one for each of the seven tickers
    for kind, in_every_example in KINDS_IN_EVERY_DRAW.items():
        assert typed[kind] >= in_every_example * examples, (kind, typed)
    assert typed['only the text before a dot held'] >= 8 * examples, typed       # a stem per dot: 6 + 2


def test_remove_of_a_ticker_the_universe_does_not_hold_changes_nothing(db, capsys):
    seed(db, watch=[definition(**AMD)])
    assert run_cli(RecordingMMR(), capsys, 'universe', 'remove', 'watch', 'BHP') == 'Symbol "BHP" not found in watch'
    assert stored(db, 'watch') == [definition(**AMD)]


@pytest.mark.parametrize('name, words', [
    ('empty', 'Universe "empty" is empty'),
    # Until 2026-12-21 a name that is no universe was called "empty" too.
    ('never_created', 'No universe named "never_created"; nothing removed'),
])
def test_remove_from_a_universe_with_no_rows_says_so_and_creates_nothing(db, capsys, name, words):
    seed(db, empty=[])
    assert run_cli(RecordingMMR(), capsys, 'universe', 'remove', name, 'BHP') == words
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


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what `universe import` may store; the rest of '
                                       'BUG-91) - `universe import` builds every field from csv text, so the '
                                       'stored conId is the str "4391" and no integer lookup finds the row')
def test_an_imported_row_has_an_integer_conid(db, capsys, tmp_path):
    """After the import the conId of each stored row is an int (or the import stored nothing):
    resolve(4391), approve and the numeric-symbol guard all look rows up by int."""
    (tmp_path / 'symbols.csv').write_text(CSV)
    run_cli(RecordingMMR(), capsys, 'universe', 'import', 'imported', str(tmp_path / 'symbols.csv'))
    assert [type(row.conId) for row in stored(db, 'imported')] in ([int, int], [])


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what `universe import` may store; the rest of '
                                       'BUG-91) - `universe import` stores a row with no conId, security type '
                                       'or currency when the file has no such column')
def test_an_import_never_stores_a_row_without_an_identity(db, capsys, tmp_path):
    """A CSV with only a `symbol` column: nothing without a positive integer conId and a
    non-blank symbol, security type and currency enters the catalogue (X03 property 3)."""
    (tmp_path / 'tickers.csv').write_text('symbol\nAMD\nBHP\n')
    run_cli(RecordingMMR(), capsys, 'universe', 'import', 'imported', str(tmp_path / 'tickers.csv'))
    for row in stored(db, 'imported'):
        assert type(row.conId) is int and row.conId > 0, f'conId {row.conId!r}'
        assert row.symbol and row.secType and row.currency


def test_the_data_summary_name_map_survives_an_import_without_a_conid_column(db, capsys, tmp_path):
    (tmp_path / 'tickers.csv').write_text('symbol\nAMD\n')
    seed(db, watch=[definition(**BHP_ASX)])
    run_cli(RecordingMMR(), capsys, 'universe', 'import', 'imported', str(tmp_path / 'tickers.csv'))
    assert mmr_cli._conid_symbol_map(UniverseAccessor(db, LIBRARY)) == {4036812: 'BHP'}


@pytest.mark.xfail(strict=True, reason='decision needed: 19 (what `universe import` may store; the rest of '
                                       'BUG-91) - an imported row answers the ticker with a text conId that no '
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


# ---------------------------------------------------------------------------
# remove: nothing removed is a failure, and is said as one (2026-12-21)
# ---------------------------------------------------------------------------
#
# `mmr --json universe remove nope BHP` on the paper stack: nothing on standard output, exit
# status 0, and on standard error, in yellow, `Universe "nope" is empty` - of a universe that
# does not exist. The three ways `remove` removes nothing are failures now, each one document
# under --json.

@pytest.mark.parametrize('argv, words', [
    (('universe', 'remove', 'nope', 'BHP'), 'No universe named "nope"; nothing removed'),
    (('universe', 'remove', 'empty', 'BHP'), 'Universe "empty" is empty'),
    (('universe', 'remove', 'watch', 'AMD'), 'Symbol "AMD" not found in watch'),
], ids=['no such universe', 'an empty universe', 'no such symbol'])
def test_remove_that_removes_nothing_fails_and_says_which_it_was(db, told, argv, words):
    watch = [definition(**BHP_ASX), definition(**STM_PARIS)]
    seed(db, watch=watch, empty=[])

    out, status, _ = told(*argv)
    assert (out, status) == (words, 1)

    out, status, _ = told('--json', *argv)
    assert json.loads(out) == {'success': False, 'message': words} and status == 1
    assert stored(db, 'watch') == watch


def test_remove_that_removes_something_is_the_success_it_was(db, told):
    seed(db, watch=[definition(**BHP_ASX), definition(**STM_PARIS)])

    out, status, _ = told('universe', 'remove', 'watch', 'BHP')

    assert (out, status) == ('Removed BHP from watch', 0)
    assert stored(db, 'watch') == [definition(**STM_PARIS)]
