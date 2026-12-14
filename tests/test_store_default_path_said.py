"""A store that opens its DEFAULT file in place of the path it was given says so, at ERROR.

Four storage classes take a `duckdb_path` and use it as given only when it ends in `.duckdb` or
starts with `/` or `~`; anything else - an empty path, `data/mmr.db`, a host name left over from
the store this one replaced - selects `~/.mmr/data.duckdb`. That is today's behaviour and it is
NOT changed here (whether such a path should be refused is the owner's decision 214, BUG-384).
What was missing is any word about it: a trader started with `duckdb_path: data/mmr.db` reads its
instrument catalogue and its price history from the default file - created on the spot, empty -
while its event store and its journals use the path as typed, every symbol fails to resolve, and
nothing says why.

The four places: `UniverseAccessor` (the catalogue), `TickData` (through `Data.__init__`),
`DictData` (the object store) and `TickStorage` (which chooses the file at each use).

What these tests hold:
  1. the file that is opened is the one opened before (the default, for a path that is not
     accepted; the path itself otherwise);
  2. a replacement is one ERROR line that names the path given and the file used;
  3. a path that is used as given says nothing;
  4. `TickStorage`, which makes the choice again at every query, says it once and not per query.
"""
from __future__ import annotations

import logging
import os

import pytest

import trader.data.data_access as data_access
import trader.data.universe as universe_module
from trader.data.data_access import DictData, TickData, TickStorage
from trader.data.universe import UniverseAccessor


DEFAULT = '/the/default/place/data.duckdb'

#: Paths no store uses as given (the rule: ends in `.duckdb`, or starts with `/` or `~`).
NOT_ACCEPTED = ['', 'data/mmr.db', 'localhost', None]

#: Paths every store uses as given.
ACCEPTED = ['/var/data/mmr.duckdb', '/var/data/catalogue', '~/mmr/data/mmr.duckdb', '~/mmr/catalogue',
            'data/mmr.duckdb', 'mmr.duckdb']


@pytest.fixture
def opened(monkeypatch):
    """Every database file a store of this test opens, in order - and none is really opened."""
    files = []

    class Opened:
        def __init__(self, db_path=None):
            files.append(db_path)

    monkeypatch.setattr(universe_module, 'DuckDBObjectStore', Opened)
    monkeypatch.setattr(data_access, 'DuckDBObjectStore', Opened)
    monkeypatch.setattr(data_access, 'DuckDBDataStore', Opened)
    monkeypatch.setattr(universe_module, '_default_db_path', lambda: DEFAULT)
    monkeypatch.setattr(data_access, '_default_db_path', lambda: DEFAULT)
    return files


def _catalogue(path):
    return UniverseAccessor(path, 'Universes')


def _tick_data(path):
    return TickData(path, 'bardata_1 day')


def _dict_data(path):
    return DictData(path, 'Objects')


def _tick_storage(path):
    storage = TickStorage(path)
    storage._store()                    # the store chooses its file when it is used
    return storage


STORES = {
    'UniverseAccessor': _catalogue,
    'TickData': _tick_data,
    'DictData': _dict_data,
    'TickStorage': _tick_storage,
}


def _errors(caplog):
    return [record for record in caplog.records if record.levelno >= logging.ERROR]


@pytest.mark.parametrize('path', NOT_ACCEPTED, ids=repr)
@pytest.mark.parametrize('store', sorted(STORES))
def test_a_replaced_path_opens_the_default_file_as_before_and_is_one_error_naming_both(
        opened, caplog, store, path):
    caplog.set_level(logging.DEBUG)
    built = STORES[store](path)

    assert opened == [DEFAULT]                      # which file is opened: unchanged
    assert built.duckdb_path == path                # and the store still remembers what it was given

    errors = _errors(caplog)
    assert len(errors) == 1, [record.getMessage() for record in caplog.records]
    said = errors[0].getMessage()
    assert errors[0].levelno == logging.ERROR
    assert repr(path) in said                       # the path it was given ('' reads as '')
    assert DEFAULT in said                          # the file it uses
    assert store in said                            # and which store


@pytest.mark.parametrize('path', ACCEPTED)
@pytest.mark.parametrize('store', sorted(STORES))
def test_a_path_that_is_used_as_given_says_nothing(opened, caplog, store, path):
    caplog.set_level(logging.DEBUG)
    STORES[store](path)

    assert opened == [path]
    assert [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING] == []


def test_tick_storage_says_it_once_and_not_at_every_query(opened, caplog):
    """`TickStorage` makes the choice at every use (`_store()` is called by each query). A line
    per query would bury the log of a process that reads a few hundred series."""
    caplog.set_level(logging.DEBUG)
    storage = TickStorage('data/mmr.db')
    assert _errors(caplog) == []                    # nothing has been replaced yet
    for _ in range(5):
        storage._store()

    assert opened == [DEFAULT] * 5                  # the same file every time, as before
    assert len(_errors(caplog)) == 1

    another = TickStorage('data/mmr.db')            # another store is another replacement
    another._store()
    assert len(_errors(caplog)) == 2


def test_tick_storage_says_it_again_for_another_path(opened, caplog):
    """The path is an attribute and the choice is made from it at each use: a store whose path is
    changed to another one that is not accepted has replaced another path."""
    caplog.set_level(logging.DEBUG)
    storage = TickStorage('data/mmr.db')
    storage._store()
    storage.duckdb_path = ''
    storage._store()
    storage._store()
    storage.duckdb_path = '/var/data/mmr.duckdb'
    storage._store()

    assert opened == [DEFAULT, DEFAULT, DEFAULT, '/var/data/mmr.duckdb']
    said = [record.getMessage() for record in _errors(caplog)]
    assert len(said) == 2
    assert repr('data/mmr.db') in said[0] and repr('') in said[1]


def test_the_series_store_a_tick_storage_hands_out_says_its_own_replacement(opened, caplog):
    """`TickStorage.get_tickdata` builds a `TickData` on the same path: that is another store
    opening the default file, and it says so itself."""
    from trader.objects import BarSize

    caplog.set_level(logging.DEBUG)
    TickStorage('').get_tickdata(BarSize.Days1)

    assert opened == [DEFAULT]
    said = [record.getMessage() for record in _errors(caplog)]
    assert len(said) == 1 and 'TickData' in said[0] and DEFAULT in said[0]


def test_with_the_real_stores_the_line_names_the_real_default_file(monkeypatch, tmp_path, caplog):
    """Nothing stood in for: the real default path (under a scratch home), the real stores, a
    real file. The catalogue written through a replaced path is in the default file."""
    monkeypatch.setenv('HOME', str(tmp_path))
    default = os.path.join(str(tmp_path), '.mmr', 'data.duckdb')
    assert data_access._default_db_path() == default        # the scratch home is in force

    caplog.set_level(logging.DEBUG)
    accessor = UniverseAccessor('data/mmr.db', 'Universes')
    objects = DictData('', 'Objects')
    ticks = TickStorage('localhost')
    assert ticks.list_libraries() == []
    assert ticks.list_libraries() == []

    assert os.path.isfile(default)                           # the file that was opened
    assert not os.path.exists('data/mmr.db')
    assert os.path.realpath(accessor.library.db_path) == os.path.realpath(default)
    assert os.path.realpath(objects.object_store.db_path) == os.path.realpath(default)

    said = [record.getMessage() for record in _errors(caplog)]
    assert len(said) == 3, said
    for line, given, store in zip(said, ('data/mmr.db', '', 'localhost'),
                                  ('UniverseAccessor', 'DictData', 'TickStorage')):
        assert repr(given) in line and default in line and store in line

    caplog.clear()
    proper = str(tmp_path / 'proper' / 'mmr.duckdb')
    UniverseAccessor(proper, 'Universes')
    DictData(proper, 'Objects')
    assert TickStorage(proper).list_libraries() == []
    assert os.path.isfile(proper)
    assert [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING] == []
