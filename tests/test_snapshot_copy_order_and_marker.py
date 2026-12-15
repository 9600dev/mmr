"""What one snapshot copies first, and what its restore says about it (BUG-81).

The owner's decision 10 (17iv): "snapshots copy the order journal first" -
the SQLite execution journals before any DuckDB file - and the restore marker
records when each was copied. The executor writes a fill to its inventory
(DuckDB) before its journal (SQLite) calls the intent FILLED, so a journal
copy that is the EARLIER of the two is never ahead of the inventory it is
restored beside. What that does to a restart is in
tests/test_snapshot_pair_skew.py; what it does to exits in
tests/test_snapshot_copy_order_exits_at_the_broker.py. Here: the order
itself, the two marker keys, and that a snapshot taken before the change
restores as it did.

Real ``run_backup`` / ``restore_snapshot`` on real DuckDB and SQLite files.
"""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
from pathlib import Path

import duckdb
import pytest

from trader.data import db_backup
from trader.data.db_backup import MANIFEST, RESTORE_MARKER, restore_snapshot, run_backup

INVENTORY, JOURNAL, HISTORY = 'mmr.duckdb', 'mmr.duckdb.execution.sqlite3', 'mmr_history.duckdb'


def _duckdb(path: Path, label: str):
    con = duckdb.connect(str(path))
    con.execute('CREATE TABLE origin (label VARCHAR)')
    con.execute('INSERT INTO origin VALUES (?)', [label])
    con.close()


def _sqlite(path: Path, label: str):
    con = sqlite3.connect(path)
    con.execute('CREATE TABLE origin (label TEXT)')
    con.execute('INSERT INTO origin VALUES (?)', (label,))
    con.commit()
    con.close()


def _stack(data: Path, names=(INVENTORY, JOURNAL, HISTORY)) -> Path:
    data.mkdir()
    for name in names:
        (_sqlite if name.endswith('.sqlite3') else _duckdb)(data / name, name)
    return data


def _copies_as_made(monkeypatch) -> list:
    """The names in the order run_backup copied them (it hashes each copy
    right after making it)."""
    made, real_sha256 = [], db_backup._sha256

    def sha256(path):
        made.append(Path(path).name)
        return real_sha256(path)

    monkeypatch.setattr(db_backup, '_sha256', sha256)
    return made


def _instant(text: str) -> dt.datetime:
    return dt.datetime.fromisoformat(text)


# ── rule 1: the order of the copies ──────────────────────────────────────────

def test_every_journal_is_copied_before_any_duckdb_file_each_group_in_name_order(tmp_path, monkeypatch):
    names = ['a.duckdb', 'b.sqlite3', INVENTORY, JOURNAL, HISTORY, 'zz.sqlite3']
    data = _stack(tmp_path / 'data', names)
    made = _copies_as_made(monkeypatch)

    summary = run_backup(data, tmp_path / 'backups', name='nightly')

    expected = ['b.sqlite3', JOURNAL, 'zz.sqlite3', 'a.duckdb', INVENTORY, HISTORY]
    assert made == expected
    manifest = json.loads(Path(summary['manifest']).read_text())
    assert [item['db'] for item in manifest['databases']] == expected, 'the manifest is not in copy order'
    assert summary['databases'] == manifest['databases']
    stamps = [stamp for item in manifest['databases']
              for stamp in (_instant(item['started_at']), _instant(item['completed_at']))]
    assert stamps == sorted(stamps), 'the instants of the copies are not in the order of the list'
    # ... and nothing else about the snapshot moved with it.
    assert (summary['complete'], manifest['inventory_stable'], summary['ok']) == (True, True, True)
    assert sorted(path.name for path in Path(summary['dir']).iterdir()) == sorted(names + [MANIFEST])


def test_the_inventory_of_a_directory_is_still_listed_by_name(tmp_path):
    """``_database_files`` is what a snapshot's inventory is compared with -
    before and after the copies, and against the manifest at a restore. The
    copy order is ``_copy_order``'s; the listing itself stays by name."""
    data = _stack(tmp_path / 'data', ['a.duckdb', 'b.sqlite3', INVENTORY, JOURNAL, HISTORY])

    listed = db_backup._database_files(data)

    assert [path.name for path in listed] == ['a.duckdb', 'b.sqlite3', INVENTORY, JOURNAL, HISTORY]
    assert [path.name for path in db_backup._copy_order(listed)] == [
        'b.sqlite3', JOURNAL, 'a.duckdb', INVENTORY, HISTORY]
    assert [path.name for path in listed] == sorted(path.name for path in listed), '_copy_order re-ordered its input'


# ── rule 2: what the restore writes into the marker ──────────────────────────

def test_the_marker_says_when_each_database_was_copied_from_the_manifest_and_nothing_else(tmp_path, monkeypatch):
    data = _stack(tmp_path / 'data')
    summary = run_backup(data, tmp_path / 'backups', name='nightly')
    manifest = json.loads(Path(summary['manifest']).read_text())
    # The restore's own clock reads a day nobody copied anything on.
    monkeypatch.setattr(db_backup, '_utcnow', lambda: '2031-01-01T00:00:00+00:00')

    marker = restore_snapshot(summary['dir'], tmp_path / 'volume')

    assert marker == json.loads((tmp_path / 'volume' / RESTORE_MARKER).read_text())
    assert marker['databases'] == [
        {'db': item['db'], 'engine': item['engine'], 'started_at': item['started_at'],
         'completed_at': item['completed_at']} for item in manifest['databases']]
    assert [(item['db'], item['engine']) for item in marker['databases']] == [
        (JOURNAL, 'sqlite'), (INVENTORY, 'duckdb'), (HISTORY, 'duckdb')]
    assert marker['journal_copied_first'] is True
    assert marker['restored_at'] == '2031-01-01T00:00:00+00:00'
    assert all('2031' not in str(value) for item in marker['databases'] for value in item.values()), (
        'an instant of the marker was read from the restore\'s clock')
    # What the marker said before is still there, word for word.
    assert {key: marker[key] for key in ('version', 'snapshot_id', 'snapshot_started_at', 'snapshot_completed_at',
                                         'status', 'reason')} == {
        'version': 1, 'snapshot_id': 'nightly', 'snapshot_started_at': manifest['started_at'],
        'snapshot_completed_at': manifest['completed_at'], 'status': 'BROKER_RECONCILIATION_REQUIRED',
        'reason': 'Per-database snapshot interval and post-snapshot broker activity must be reconciled.'}


def _stamp(second):
    """A second of 03:17 UTC; a string is taken as it is, None is no instant."""
    return second if second is None or isinstance(second, str) else f'2026-12-14T03:17:{second:02d}+00:00'


def _copy(name, started, completed):
    engine = 'sqlite' if name.endswith('.sqlite3') else 'duckdb'
    return {'db': name, 'engine': engine, 'ok': True, 'started_at': _stamp(started), 'completed_at': _stamp(completed)}


# (the manifest's list, in its order) -> journal_copied_first
THE_FLAG = [
    # by the instants, whatever the order of the list
    ('journal then inventory', [_copy(JOURNAL, 1, 2), _copy(INVENTORY, 3, 4)], True),
    ('listed inventory first, copied journal first', [_copy(INVENTORY, 3, 4), _copy(JOURNAL, 1, 2)], True),
    ('inventory then journal', [_copy(INVENTORY, 1, 2), _copy(JOURNAL, 3, 4)], False),
    ('listed journal first, copied inventory first', [_copy(JOURNAL, 3, 4), _copy(INVENTORY, 1, 2)], False),
    ('the inventory copy started while the journal copy ran', [_copy(JOURNAL, 1, 4), _copy(INVENTORY, 3, 6)], False),
    ('the journal copy completed at the instant the next started', [_copy(JOURNAL, 1, 2), _copy(INVENTORY, 2, 3)], True),
    # every journal before any duckdb, not only the first of each
    ('two journals, three duckdb files, journals first',
     [_copy('b.sqlite3', 1, 2), _copy(JOURNAL, 3, 4), _copy('a.duckdb', 5, 6), _copy(INVENTORY, 7, 8),
      _copy(HISTORY, 9, 10)], True),
    ('the name order of today: the journal between the two duckdb files',
     [_copy(INVENTORY, 1, 2), _copy(JOURNAL, 3, 4), _copy(HISTORY, 5, 6)], False),
    ('one journal copied after one duckdb file',
     [_copy(JOURNAL, 1, 2), _copy('a.duckdb', 3, 4), _copy('zz.sqlite3', 5, 6), _copy(INVENTORY, 7, 8)], False),
    # one kind only: there is no pair to be skewed
    ('duckdb files only', [_copy(INVENTORY, 1, 2), _copy(HISTORY, 3, 4)], None),
    ('a journal only', [_copy(JOURNAL, 1, 2)], None),
    # instants that cannot be read show nothing
    ('no instants', [_copy(JOURNAL, None, None), _copy(INVENTORY, None, None)], False),
    ('an instant that is not one', [_copy(JOURNAL, 1, 'soon'), _copy(INVENTORY, 3, 4)], False),
    ('an instant with no offset beside one with',
     [_copy(JOURNAL, 1, '2026-12-14T03:17:02'), _copy(INVENTORY, 3, 4)], False),
]


@pytest.mark.parametrize('copies, expected', [case[1:] for case in THE_FLAG], ids=[case[0] for case in THE_FLAG])
def test_journal_copied_first_is_read_from_the_instants_of_the_copies(copies, expected):
    assert db_backup._journal_copied_first(copies) is expected


@pytest.mark.parametrize('listed_first, copied_first, expected', [
    (JOURNAL, INVENTORY, False),        # the list says journal first; the instants say otherwise
    (INVENTORY, JOURNAL, True),         # ... and the other way round
])
def test_a_restore_reads_the_flag_from_the_manifests_instants_not_from_its_order(tmp_path, listed_first,
                                                                              copied_first, expected):
    """Through the real restore, on a real snapshot whose manifest lists the
    two copies in one order and dates them in the other."""
    data = _stack(tmp_path / 'data', [INVENTORY, JOURNAL])
    summary = run_backup(data, tmp_path / 'backups', name='nightly')
    path = Path(summary['manifest'])
    manifest = json.loads(path.read_text())
    by_name = {item['db']: item for item in manifest['databases']}
    early, late = [(item['started_at'], item['completed_at']) for item in manifest['databases']]
    for name, (started, completed) in ((copied_first, early), (INVENTORY if copied_first == JOURNAL else JOURNAL, late)):
        by_name[name].update(started_at=started, completed_at=completed)
    manifest['databases'] = [by_name[listed_first], by_name[INVENTORY if listed_first == JOURNAL else JOURNAL]]
    path.write_text(json.dumps(manifest))

    marker = restore_snapshot(summary['dir'], tmp_path / 'volume')

    assert [item['db'] for item in marker['databases']] == [item['db'] for item in manifest['databases']]
    assert marker['journal_copied_first'] is expected


def test_a_snapshot_of_one_kind_has_no_order_to_report(tmp_path):
    data = _stack(tmp_path / 'data', [INVENTORY, HISTORY])
    summary = run_backup(data, tmp_path / 'backups', name='nightly')

    marker = restore_snapshot(summary['dir'], tmp_path / 'volume')

    assert marker['journal_copied_first'] is None
    assert [item['db'] for item in marker['databases']] == [INVENTORY, HISTORY]


# ── rule 3: a snapshot taken before the change ───────────────────────────────

def _label(path: Path) -> str:
    if path.suffix == '.sqlite3':
        con = sqlite3.connect(path)
    else:
        con = duckdb.connect(str(path), read_only=True)
    try:
        return con.execute('SELECT label FROM origin').fetchone()[0]
    finally:
        con.close()


def test_a_snapshot_copied_inventory_first_restores_as_it_did_and_its_marker_says_so(tmp_path, monkeypatch):
    """A snapshot already in backups/ was copied in name order - the inventory
    before the journal. It is made here the way it was made: the same
    run_backup with the copy order it had."""
    data = _stack(tmp_path / 'data')
    with monkeypatch.context() as then:
        made = _copies_as_made(then)
        then.setattr(db_backup, '_copy_order', lambda databases: list(databases))
        summary = run_backup(data, tmp_path / 'backups', name='before-the-change')
    assert made == [INVENTORY, JOURNAL, HISTORY] and summary['complete'] is True
    manifest = json.loads(Path(summary['manifest']).read_text())
    assert [item['db'] for item in manifest['databases']] == [INVENTORY, JOURNAL, HISTORY]
    published, real_link = [], db_backup.os.link

    def link(source, destination, *args, **kwargs):
        published.append(Path(destination).name)
        return real_link(source, destination, *args, **kwargs)

    monkeypatch.setattr(db_backup.os, 'link', link)

    marker = restore_snapshot(summary['dir'], tmp_path / 'volume')

    assert marker['journal_copied_first'] is False
    assert [item['db'] for item in marker['databases']] == [INVENTORY, JOURNAL, HISTORY], 'not the manifest\'s order'
    assert published == [INVENTORY, JOURNAL, HISTORY]
    assert sorted(path.name for path in (tmp_path / 'volume').iterdir()) == sorted(
        [INVENTORY, JOURNAL, HISTORY, RESTORE_MARKER])
    for name in (INVENTORY, JOURNAL, HISTORY):
        assert _label(tmp_path / 'volume' / name) == name
        assert db_backup._sha256(tmp_path / 'volume' / name) == db_backup._sha256(Path(summary['dir']) / name)


def test_a_manifest_with_no_instants_still_restores(tmp_path):
    """Nothing about the marker's new keys is a reason to refuse a restore: a
    manifest whose copies carry no instants restores, and the marker says
    what it can - the names, and that the journal is not shown to be first."""
    data = _stack(tmp_path / 'data', [INVENTORY, JOURNAL])
    summary = run_backup(data, tmp_path / 'backups', name='nightly')
    path = Path(summary['manifest'])
    manifest = json.loads(path.read_text())
    for item in manifest['databases']:
        del item['started_at'], item['completed_at'], item['engine']
    path.write_text(json.dumps(manifest))

    marker = restore_snapshot(summary['dir'], tmp_path / 'volume')

    assert marker['databases'] == [
        {'db': JOURNAL, 'engine': None, 'started_at': None, 'completed_at': None},
        {'db': INVENTORY, 'engine': None, 'started_at': None, 'completed_at': None}]
    assert marker['journal_copied_first'] is False
    assert _label(tmp_path / 'volume' / INVENTORY) == INVENTORY


# ── rule 4: what a restore does with the names is still by name ──────────────

def test_a_restore_of_a_journal_first_snapshot_publishes_and_refuses_in_name_order(tmp_path, monkeypatch):
    """The manifest is in copy order now; the order a restore publishes in,
    and the order its refusal names leftover logs in, are the names' - as they
    were when the manifest was in name order too."""
    data = _stack(tmp_path / 'data')
    summary = run_backup(data, tmp_path / 'backups', name='nightly')
    assert [item['db'] for item in summary['databases']] == [JOURNAL, INVENTORY, HISTORY]
    target = tmp_path / 'volume'
    target.mkdir()
    for leftover in (JOURNAL + '-wal', INVENTORY + '.wal', HISTORY + '.wal'):
        (target / leftover).write_bytes(b'')

    with pytest.raises(FileExistsError) as refused:
        restore_snapshot(summary['dir'], target)

    said = str(refused.value)
    assert said.index(INVENTORY + '.wal') < said.index(JOURNAL + '-wal') < said.index(HISTORY + '.wal')
    for leftover in list(target.iterdir()):
        leftover.unlink()
    published, real_link = [], db_backup.os.link

    def link(source, destination, *args, **kwargs):
        published.append(Path(destination).name)
        return real_link(source, destination, *args, **kwargs)

    monkeypatch.setattr(db_backup.os, 'link', link)
    restore_snapshot(summary['dir'], target)

    assert published == [INVENTORY, JOURNAL, HISTORY]
