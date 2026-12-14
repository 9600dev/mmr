"""`restore_snapshot` and the restore marker at every point they can die.

A restored journal is OLDER than the broker. The only thing that keeps a
trader started on it from opening new exposure is the marker
`BROKER_RECONCILIATION_REQUIRED.json` beside the databases: every open is
refused while it exists, and it goes away only by the operator's recorded
acknowledgment. So two files must never be apart:

  * a database published by a restore without the marker beside it is a stack
    that authorises opens from yesterday's journal;
  * a marker removed without the acknowledgment record is opens re-enabled
    with nobody having said so.

Until this file nothing injected a failure into either function (gap G84 /
X06-D13, D14, D01, D02, D10, D12): the marker written AFTER the databases, a
failed restore that leaves the marker or leaves the databases, an
acknowledgment that removes the marker first, an unreadable marker read as
absent, a marker-only or journal-only or database-only target accepted as
empty, a manifest whose version, names or inventory nobody checks - each
passed the 242 tests of the eight backup files.

The method: every filesystem call the function makes is counted on a run that
succeeds; then the function is run once per call with THAT call failing. At
every call of every run - the points at which the process could die - and
again after the failure has propagated, the two rules above are checked on
what is actually in the directory.
"""
import datetime as dt
import errno
import hashlib
import io
import json
import os
import re
import shutil
import sqlite3
import threading
from pathlib import Path

import duckdb
import pytest

from trader.data import db_backup
from trader.data.db_backup import (ACKNOWLEDGED_MARKER_PREFIX, MANIFEST, RESTORE_MARKER, acknowledge_restore_marker,
                                   read_restore_marker, restore_snapshot, run_backup)
from trader.data.execution_journal import ExecutionJournal

DATABASES = ['mmr.duckdb', 'mmr.duckdb.execution.sqlite3', 'mmr_history.duckdb']


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ── every filesystem call, seen and optionally failed ────────────────────────

class Filesystem:
    """Counts the filesystem calls made by the code under test (on this thread,
    while `run` is active), lets a check look at the disk before each one, and
    fails the chosen one."""

    CALLS = [(os, 'mkdir'), (os, 'open'), (os, 'fsync'), (os, 'replace'), (os, 'link'), (os, 'unlink'),
             (os, 'rmdir'), (shutil, 'copyfile'), (io, 'open')]

    def __init__(self, monkeypatch):
        self.thread = threading.current_thread()
        self.active = False
        self.calls: list[str] = []
        self.fail_at = None
        self.before_each = lambda index, label: None
        for module, name in self.CALLS:
            monkeypatch.setattr(module, name, self._wrap(getattr(module, name), f'{module.__name__}.{name}'))

    def _wrap(self, real, label):
        def call(*args, **kwargs):
            if not self.active or threading.current_thread() is not self.thread:
                return real(*args, **kwargs)
            index = len(self.calls)
            self.calls.append(label)
            self.active = False                    # the check's own reads are not the code under test
            try:
                self.before_each(index, label)
            finally:
                self.active = True
            if index == self.fail_at:
                raise OSError(errno.EIO, f'injected failure at filesystem call {index} ({label})')
            return real(*args, **kwargs)
        return call

    def run(self, function, fail_at=None):
        self.calls, self.fail_at, self.active = [], fail_at, True
        try:
            return 'returned', function()
        except AssertionError:
            raise                                  # a check of `before_each` failed: that is the finding
        except Exception as ex:
            return 'raised', ex
        finally:
            self.active = False


@pytest.fixture
def filesystem(monkeypatch):
    return Filesystem(monkeypatch)


# ── a real snapshot: two DuckDB files and the execution journal ──────────────

@pytest.fixture(scope='module')
def snapshot(tmp_path_factory):
    root = tmp_path_factory.mktemp('recovery')
    data = root / 'data'
    data.mkdir()
    for name, rows in (('mmr.duckdb', [(1, 'proposal')]), ('mmr_history.duckdb', [(7, 'bar'), (8, 'bar')])):
        con = duckdb.connect(str(data / name))
        con.execute('CREATE TABLE t (id INTEGER, what VARCHAR)')
        con.executemany('INSERT INTO t VALUES (?, ?)', rows)
        con.close()
    journal = ExecutionJournal(str(data / 'mmr.duckdb'))
    with journal.transaction() as conn:
        conn.execute("INSERT INTO execution_intents VALUES ('open-1', 'orb_amd', 4391, 'OPEN', 'FILLED', '{}', 1.0)")
    journal.close()
    summary = run_backup(data, root / 'backups', name='recovery')
    assert summary['complete'] and [item['db'] for item in summary['databases']] == [
        'mmr.duckdb.execution.sqlite3', 'mmr.duckdb', 'mmr_history.duckdb'], 'copied: the journal, then by name'
    directory = Path(summary['dir'])
    manifest = json.loads((directory / MANIFEST).read_text())
    return directory, {item['db']: item['sha256'] for item in manifest['databases']}


def _state(target: Path, checksums: dict) -> str:
    """What a process started on `target` right now would find."""
    if not target.exists():
        return 'nothing'
    present = sorted(path.name for path in target.iterdir()
                     if path.is_file() and path.suffix in ('.duckdb', '.sqlite3'))
    marker = target / RESTORE_MARKER
    if marker.exists():
        parsed = json.loads(marker.read_text())             # whenever it exists it is whole
        assert parsed['status'] == 'BROKER_RECONCILIATION_REQUIRED'
    for name in present:
        assert _sha(target / name) == checksums[name], f'{name} is visible but is not the snapshot copy'
    if not present:
        return 'marker alone' if marker.exists() else 'nothing'
    if not marker.exists():
        return f'databases WITHOUT the marker: {present}'
    return 'the snapshot, marked' if present == sorted(checksums) else f'marked, partly published: {present}'


def test_no_database_is_ever_visible_without_the_marker_and_a_failed_restore_leaves_nothing(snapshot, filesystem,
                                                                                         tmp_path):
    """At EVERY filesystem call of a restore, and after a failure at each."""
    directory, checksums = snapshot
    seen = []

    def at_each_call(index, label, target=None):
        state = _state(target, checksums)
        seen.append(state)
        assert 'WITHOUT' not in state, f'before call {index} ({label}): {state}'

    def attempt(target, fail_at=None):
        filesystem.before_each = lambda index, label: at_each_call(index, label, target)
        return filesystem.run(lambda: restore_snapshot(directory, target), fail_at)

    outcome, marker = attempt(tmp_path / 'clean')
    assert outcome == 'returned' and marker['status'] == 'BROKER_RECONCILIATION_REQUIRED'
    calls = list(filesystem.calls)
    assert calls.count('os.link') == 3 and calls.count('shutil.copyfile') == 3, calls
    assert _state(tmp_path / 'clean', checksums) == 'the snapshot, marked'
    assert 'marked, partly published: ' + str(DATABASES[:1]) in seen, 'no call was observed between two publications'

    survived = []
    for index, label in enumerate(calls):
        target = tmp_path / f'fail-{index}'
        outcome, result = attempt(target, fail_at=index)
        assert filesystem.calls[index] == label, 'the call sequence changed between runs'
        state = _state(target, checksums)
        if outcome == 'returned':
            # A failure the restore can absorb (e.g. creating a directory that exists).
            assert state == 'the snapshot, marked', f'call {index} ({label}) failed quietly and left: {state}'
            survived.append(label)
            continue
        assert isinstance(result, OSError) and 'injected failure' in str(result), result
        assert state in ('nothing', 'the snapshot, marked'), (
            f'a restore that failed at call {index} ({label}) left: {state}')
        if state == 'nothing':
            # ... and can simply be run again.
            outcome, _ = filesystem.run(lambda: restore_snapshot(directory, target))
            assert outcome == 'returned' and _state(target, checksums) == 'the snapshot, marked', (index, label)
    assert len(survived) < len(calls) / 2


def test_the_marker_is_written_before_the_first_database_is_published(snapshot, filesystem, tmp_path):
    """The order itself, as one sentence: when the first database appears, the
    marker is already there."""
    directory, checksums = snapshot
    target = tmp_path / 'restored'
    marker_at_publication = []
    filesystem.before_each = lambda index, label: (
        marker_at_publication.append((target / RESTORE_MARKER).exists()) if label == 'os.link' else None)

    assert filesystem.run(lambda: restore_snapshot(directory, target))[0] == 'returned'

    assert marker_at_publication == [True, True, True]


@pytest.mark.parametrize('failing_link', [0, 1, 2])
def test_a_restore_that_fails_while_publishing_takes_back_what_it_published(snapshot, tmp_path, monkeypatch,
                                                                         failing_link):
    """The plain two-line version of the rollback: fail the n-th publication."""
    directory, _ = snapshot
    target = tmp_path / 'restored'
    real_link, links = os.link, []

    def link(source, destination, *args, **kwargs):
        links.append(Path(destination).name)
        if len(links) == failing_link + 1:
            raise OSError(errno.ENOSPC, 'No space left on device')
        return real_link(source, destination, *args, **kwargs)

    monkeypatch.setattr(db_backup.os, 'link', link)
    with pytest.raises(OSError, match='No space left'):
        restore_snapshot(directory, target)

    assert links == DATABASES[:failing_link + 1]
    assert [path.name for path in target.iterdir() if not path.name.startswith('.')] == []


def test_the_copies_are_staged_inside_the_target_and_nothing_of_the_staging_is_left(snapshot, tmp_path, monkeypatch):
    """Publication is a hard link, which exists only within one filesystem:
    the data directory is a volume of its own, the system's temporary
    directory is not in it. The target may be a path that does not exist yet."""
    directory, _ = snapshot
    target = tmp_path / 'not' / 'yet' / 'there'
    real_link, linked = os.link, []

    def link(source, destination, *args, **kwargs):
        linked.append((Path(source), Path(destination)))
        return real_link(source, destination, *args, **kwargs)

    monkeypatch.setattr(db_backup.os, 'link', link)
    restore_snapshot(directory, target)

    assert [published.name for _, published in linked] == DATABASES
    for staged, published in linked:
        assert published.parent == target and staged.name == published.name
        assert staged.parent.parent == target, f'{staged} was staged outside the directory it is published in'
    assert sorted(path.name for path in target.iterdir()) == sorted(DATABASES + [RESTORE_MARKER])


# ── what counts as an empty target ───────────────────────────────────────────

def _database(path: Path):
    con = duckdb.connect(str(path))
    con.execute('CREATE TABLE live (x INTEGER)')
    con.execute('INSERT INTO live VALUES (99)')
    con.close()


def _journal(path: Path):
    with sqlite3.connect(path) as con:
        con.execute('CREATE TABLE live (x INTEGER)')
        con.execute('INSERT INTO live VALUES (99)')
    con.close()


def _marker(path: Path):
    path.write_text(json.dumps({'status': 'BROKER_RECONCILIATION_REQUIRED', 'snapshot_id': 'an earlier restore'}))


@pytest.mark.parametrize('name, make', [
    ('mmr.duckdb', _database),                               # a trading database, no marker
    ('mmr_history.duckdb', _database),                       # any DuckDB file
    ('other.duckdb', _database),                             # ... whatever it is called
    ('mmr.duckdb.execution.sqlite3', _journal),              # only the journal
    ('audit.sqlite3', _journal),                             # any SQLite file
    (RESTORE_MARKER, _marker),                               # only the marker of an earlier restore
])
def test_each_thing_that_makes_a_target_not_empty_is_enough_on_its_own(snapshot, tmp_path, name, make):
    directory, _ = snapshot
    target = tmp_path / 'data'
    target.mkdir()
    make(target / name)
    before = {path.name: _sha(path) for path in target.iterdir()}

    with pytest.raises(FileExistsError,
                       match='^restore refuses to overwrite an existing database or recovery marker$'):
        restore_snapshot(directory, target)

    assert {path.name: _sha(path) for path in target.iterdir()} == before, 'a refused restore changed the target'


def test_files_that_are_not_databases_do_not_stop_a_restore(snapshot, tmp_path):
    """Today's rule, stated: only `*.duckdb`, `*.sqlite3` and the marker count.
    (That it does not look at their sidecars is BUG-84, pinned in
    tests/test_restore_target_sidecars.py.)"""
    directory, checksums = snapshot
    target = tmp_path / 'data'
    target.mkdir()
    (target / 'notes.txt').write_text('kept')
    (target / 'mmr.duckdb.pre_compact_20261114T010203Z').write_bytes(b'an old file compaction kept')
    (target / '.db_in_container_volume').write_text('shadow marker')
    (target / 'targets').mkdir()
    (target / 'old.duckdb').mkdir()                          # a directory is not a database file

    restore_snapshot(directory, target)

    assert _state(target, checksums) == 'the snapshot, marked'
    assert (target / 'notes.txt').read_text() == 'kept'


# ── which snapshots may be restored at all ───────────────────────────────────

def test_a_snapshot_directory_that_is_not_there_is_an_error_naming_it_and_no_target_is_created(tmp_path):
    """A mistyped name, or `latest` pointing at a snapshot that was removed:
    the error is about the directory asked for, not about a file inside it."""
    (tmp_path / 'backups').mkdir()
    missing = tmp_path / 'backups' / '2026-12-01T03-17-00_clean'

    with pytest.raises(FileNotFoundError) as raised:
        restore_snapshot(missing, tmp_path / 'data')

    assert Path(raised.value.filename).name == missing.name
    assert not (tmp_path / 'data').exists()


def _copy(snapshot_dir: Path, destination: Path, **manifest_changes) -> Path:
    shutil.copytree(snapshot_dir, destination)
    manifest = json.loads((destination / MANIFEST).read_text())
    manifest.update(manifest_changes)
    (destination / MANIFEST).write_text(json.dumps(manifest))
    return destination


INCOMPLETE = 'restore requires a complete, versioned backup manifest'
INVENTORY = 'backup database inventory does not match its manifest'


def _refused_before_anything_is_touched(filesystem, directory, target, message):
    outcome, error = filesystem.run(lambda: restore_snapshot(directory, target))
    assert outcome == 'raised' and isinstance(error, ValueError), error
    assert str(error) == message
    assert 'shutil.copyfile' not in filesystem.calls and 'os.link' not in filesystem.calls, (
        'the snapshot was staged or published before it was refused')
    assert not target.exists() or list(target.iterdir()) == []


@pytest.mark.parametrize('change', [
    {'version': 2}, {'version': None}, {'version': '1'},
    {'complete': False}, {'complete': 'yes'}, {'databases': []},
])
def test_only_a_complete_manifest_of_the_version_this_code_wrote_is_restored(snapshot, filesystem, tmp_path, change):
    directory, _ = snapshot
    edited = _copy(directory, tmp_path / 'snapshot', **change)

    _refused_before_anything_is_touched(filesystem, edited, tmp_path / 'data', INCOMPLETE)


def test_a_manifest_without_a_version_is_refused(snapshot, filesystem, tmp_path):
    directory, _ = snapshot
    edited = _copy(directory, tmp_path / 'snapshot')
    manifest = json.loads((edited / MANIFEST).read_text())
    del manifest['version']
    (edited / MANIFEST).write_text(json.dumps(manifest))

    _refused_before_anything_is_touched(filesystem, edited, tmp_path / 'data', INCOMPLETE)


def test_a_snapshot_with_one_failed_copy_is_refused(snapshot, filesystem, tmp_path):
    directory, _ = snapshot
    edited = _copy(directory, tmp_path / 'snapshot')
    manifest = json.loads((edited / MANIFEST).read_text())
    manifest['databases'][1]['ok'] = False
    (edited / MANIFEST).write_text(json.dumps(manifest))

    _refused_before_anything_is_touched(filesystem, edited, tmp_path / 'data', INCOMPLETE)


@pytest.mark.parametrize('ok', ['yes', 1, 'true', None, 'no entry at all'])
def test_a_copy_counts_as_good_only_when_its_entry_says_exactly_true(snapshot, filesystem, tmp_path, ok):
    """The manifest is read back from disk: a copy whose `ok` is a word, a
    number, null or missing was not recorded as verified by this code, and a
    restore must not treat it as one - as it must not for `complete` above."""
    directory, _ = snapshot
    edited = _copy(directory, tmp_path / 'snapshot')
    manifest = json.loads((edited / MANIFEST).read_text())
    if ok == 'no entry at all':
        del manifest['databases'][0]['ok']
    else:
        manifest['databases'][0]['ok'] = ok
    (edited / MANIFEST).write_text(json.dumps(manifest))

    _refused_before_anything_is_touched(filesystem, edited, tmp_path / 'data', INCOMPLETE)


def _with_databases(snapshot_dir: Path, destination: Path, edit) -> Path:
    shutil.copytree(snapshot_dir, destination)
    manifest = json.loads((destination / MANIFEST).read_text())
    edit(manifest['databases'], destination)
    (destination / MANIFEST).write_text(json.dumps(manifest))
    return destination


def _listed_twice(databases, directory):
    databases.append(dict(databases[0]))


def _not_a_database(databases, directory):
    (directory / 'notes.txt').write_text('not a database')
    databases.append({'db': 'notes.txt', 'ok': True, 'sha256': _sha(directory / 'notes.txt'), 'bytes': 14})


def _outside_the_snapshot(databases, directory):
    shutil.copyfile(directory / 'mmr.duckdb', directory.parent / 'elsewhere.duckdb')
    databases.append({'db': '../elsewhere.duckdb', 'ok': True,
                      'sha256': _sha(directory.parent / 'elsewhere.duckdb'), 'bytes': 1})


def _in_a_subdirectory(databases, directory):
    (directory / 'sub').mkdir()
    shutil.copyfile(directory / 'mmr.duckdb', directory / 'sub' / 'x.duckdb')
    databases.append({'db': 'sub/x.duckdb', 'ok': True, 'sha256': _sha(directory / 'sub' / 'x.duckdb'), 'bytes': 1})


def _not_a_name(databases, directory):
    databases[0] = dict(databases[0], db=5)


@pytest.mark.parametrize('edit', [_listed_twice, _not_a_database, _outside_the_snapshot, _in_a_subdirectory,
                                  _not_a_name])
def test_a_manifest_naming_anything_but_its_own_databases_once_each_is_refused(snapshot, filesystem, tmp_path, edit):
    """A name is one path component ending .duckdb / .sqlite3, listed once.
    Refused up front - not by a publication that collides half way."""
    directory, _ = snapshot
    edited = _with_databases(directory, tmp_path / 'snapshot', edit)

    _refused_before_anything_is_touched(filesystem, edited, tmp_path / 'data', 'backup manifest contains an invalid database identity')


def test_a_snapshot_directory_holding_a_database_its_manifest_does_not_list_is_refused(snapshot, filesystem,
                                                                                    tmp_path):
    """Otherwise a subset is restored and reported as the snapshot."""
    directory, _ = snapshot
    edited = _copy(directory, tmp_path / 'snapshot')
    _database(edited / 'unlisted.duckdb')

    _refused_before_anything_is_touched(filesystem, edited, tmp_path / 'data', INVENTORY)


def test_a_manifest_listing_fewer_databases_than_the_directory_holds_is_refused(snapshot, filesystem, tmp_path):
    directory, _ = snapshot
    edited = _with_databases(directory, tmp_path / 'snapshot', lambda databases, _: databases.pop())

    _refused_before_anything_is_touched(filesystem, edited, tmp_path / 'data', INVENTORY)


@pytest.mark.parametrize('which', DATABASES)
def test_a_copy_that_no_longer_matches_its_checksum_is_refused_whichever_database_it_is(snapshot, filesystem,
                                                                                     tmp_path, which):
    directory, _ = snapshot
    edited = _copy(directory, tmp_path / 'snapshot')
    with (edited / which).open('r+b') as damaged:
        damaged.seek(100)
        damaged.write(b'\xff\xfe\xfd')

    _refused_before_anything_is_touched(filesystem, edited, tmp_path / 'data', f'backup checksum mismatch: {which}')


@pytest.mark.parametrize('which', DATABASES)
def test_a_copy_damaged_on_its_way_into_the_target_is_never_published(snapshot, tmp_path, monkeypatch, which):
    """The second checksum: the snapshot verified, the copy of it did not."""
    directory, _ = snapshot
    target = tmp_path / 'data'
    real_copy = shutil.copyfile

    def copy(source, destination, *args, **kwargs):
        result = real_copy(source, destination, *args, **kwargs)
        if Path(destination).name == which:
            with open(destination, 'r+b') as staged:
                staged.seek(100)
                staged.write(b'\xff\xfe\xfd')
        return result

    monkeypatch.setattr(db_backup.shutil, 'copyfile', copy)
    with pytest.raises(ValueError, match=f'restored checksum mismatch: {which}'):
        restore_snapshot(directory, target)

    assert [path.name for path in target.iterdir()] == [], 'a damaged copy, or its marker, was left in the target'


def _clock_reading(monkeypatch, instant: dt.datetime):
    """The module's clock reads `instant` (UTC) when asked for UTC - and
    another hour when asked without a time zone, as a local clock would, so
    that a stamp taken from the wrong one shows."""
    real = db_backup.dt

    class Clock:
        timezone = real.timezone

        class datetime:
            @staticmethod
            def now(tz=None):
                return instant if tz is not None else instant.replace(tzinfo=None, hour=(instant.hour + 11) % 24)

    monkeypatch.setattr(db_backup, 'dt', Clock)


def test_the_marker_says_which_snapshot_was_restored_and_what_interval_it_covers(snapshot, tmp_path, monkeypatch):
    directory, _ = snapshot
    manifest = json.loads((directory / MANIFEST).read_text())
    _clock_reading(monkeypatch, dt.datetime(2026, 12, 9, 3, 17, 5, 250000, tzinfo=dt.timezone.utc))

    returned = restore_snapshot(directory, tmp_path / 'data')

    written = json.loads((tmp_path / 'data' / RESTORE_MARKER).read_text())
    assert written == returned
    assert written['version'] == 1 and written['snapshot_id'] == manifest['snapshot_id'] == 'recovery'
    assert written['snapshot_started_at'] == manifest['started_at']
    assert written['snapshot_completed_at'] == manifest['completed_at']
    assert written['status'] == 'BROKER_RECONCILIATION_REQUIRED'
    assert written['reason'] == ('Per-database snapshot interval and post-snapshot broker activity must be '
                                 'reconciled.'), 'what the operator is told the marker is waiting for'
    assert written['restored_at'] == '2026-12-09T03:17:05.250000+00:00', 'the instant of the restore, in UTC'


# ── reading the marker ───────────────────────────────────────────────────────

@pytest.mark.parametrize('as_text', [False, True])
def test_a_directory_without_a_marker_says_so_and_says_where_it_looked(tmp_path, as_text):
    assert read_restore_marker(str(tmp_path) if as_text else tmp_path) == {
        'present': False, 'path': str(tmp_path / RESTORE_MARKER), 'marker': None, 'error': None}


def test_a_marker_that_cannot_be_read_is_present_not_absent(tmp_path):
    """The runtime refuses opens on an unreadable marker; a reader that calls
    it absent would tell the operator nothing blocks them."""
    (tmp_path / RESTORE_MARKER).mkdir()                      # reading it raises an OSError that is not "missing"

    status = read_restore_marker(tmp_path)

    assert status['present'] is True and status['marker'] is None
    assert 'IsADirectoryError' in status['error'] or 'PermissionError' in status['error']
    assert status['path'] == str(tmp_path / RESTORE_MARKER)


@pytest.mark.parametrize('text, parsed', [
    ('not json at all', {'raw': 'not json at all'}),
    ('', {'raw': ''}),
    ('[1, 2]', {'raw': '[1, 2]'}),
    ('"BROKER_RECONCILIATION_REQUIRED"', {'raw': '"BROKER_RECONCILIATION_REQUIRED"'}),
    ('{}', {}),
])
def test_a_marker_with_any_content_is_present(tmp_path, text, parsed):
    (tmp_path / RESTORE_MARKER).write_text(text)

    assert read_restore_marker(tmp_path) == {
        'present': True, 'path': str(tmp_path / RESTORE_MARKER), 'marker': parsed, 'error': None}


# ── acknowledging it ─────────────────────────────────────────────────────────

def _acknowledged(directory: Path) -> list:
    records = []
    for path in sorted(directory.glob(f'{ACKNOWLEDGED_MARKER_PREFIX}*.json')):
        record = json.loads(path.read_text())                # whenever one exists it is whole
        assert record['status'] == 'BROKER_RECONCILIATION_ACKNOWLEDGED' and record['reason']
        records.append(record)
    return records


def test_the_marker_never_disappears_before_the_record_of_who_cleared_it_exists(filesystem, tmp_path):
    """At EVERY filesystem call of an acknowledgment, and after a failure at
    each: opens are either still blocked, or there is a complete record."""
    def acknowledge(directory):
        return acknowledge_restore_marker(directory, 'reviewed positions and orders against IB',
                                          actor='operator', evidence={'positions': 3})

    def at_each_call(index, label, directory):
        blocked = (directory / RESTORE_MARKER).exists()
        assert blocked or _acknowledged(directory), (
            f'before call {index} ({label}): the marker is gone and no acknowledgment record exists')

    def attempt(directory, fail_at=None):
        directory.mkdir()
        _marker(directory / RESTORE_MARKER)
        filesystem.before_each = lambda index, label: at_each_call(index, label, directory)
        return filesystem.run(lambda: acknowledge(directory), fail_at)

    outcome, record = attempt(tmp_path / 'clean')
    assert outcome == 'returned' and not (tmp_path / 'clean' / RESTORE_MARKER).exists()
    assert _acknowledged(tmp_path / 'clean')[0]['evidence'] == {'positions': 3}
    assert Path(record['path']).parent == tmp_path / 'clean'
    calls = list(filesystem.calls)
    assert 'os.unlink' in calls and 'os.replace' in calls

    for index, label in enumerate(calls):
        directory = tmp_path / f'fail-{index}'
        outcome, result = attempt(directory, fail_at=index)
        blocked = (directory / RESTORE_MARKER).exists()
        if outcome == 'raised':
            assert isinstance(result, OSError) and 'injected failure' in str(result), result
        assert blocked or _acknowledged(directory), f'failure at call {index} ({label}) cleared the marker unrecorded'
        if outcome == 'returned':
            assert not blocked, f'call {index} ({label}): acknowledged, yet the marker is still there'


def test_the_acknowledgment_keeps_the_marker_it_cleared(tmp_path):
    _marker(tmp_path / RESTORE_MARKER)

    record = acknowledge_restore_marker(tmp_path, '  reconciled  ')

    assert record['reason'] == 'reconciled' and record['actor'] == 'operator' and record['evidence'] == {}
    assert record['marker'] == {'status': 'BROKER_RECONCILIATION_REQUIRED', 'snapshot_id': 'an earlier restore'}
    assert record['marker_error'] is None and record['version'] == 1
    stored, = _acknowledged(tmp_path)
    assert stored == {key: value for key, value in record.items() if key != 'path'}
    assert not (tmp_path / RESTORE_MARKER).exists()


def test_an_unreadable_marker_can_still_be_acknowledged_and_the_record_says_it_was_unreadable(tmp_path):
    (tmp_path / RESTORE_MARKER).write_text('{{{ torn')

    record = acknowledge_restore_marker(tmp_path, 'marker was torn; reconciled by hand')

    assert record['marker'] == {'raw': '{{{ torn'}
    assert not (tmp_path / RESTORE_MARKER).exists()


def test_acknowledging_where_there_is_no_marker_is_an_error_naming_the_place_and_writes_nothing(tmp_path):
    with pytest.raises(FileNotFoundError) as raised:
        acknowledge_restore_marker(tmp_path, 'reviewed')

    assert str(raised.value) == f'no restore marker at {tmp_path / RESTORE_MARKER}'
    assert list(tmp_path.iterdir()) == []


def test_the_acknowledgment_is_stamped_with_the_utc_instant_it_was_given_at(tmp_path, monkeypatch):
    """The record is the audit trail of when opens were re-enabled: its time
    and its file name are on the clock the broker's records are on."""
    real = db_backup.dt

    class Clock:
        timezone = real.timezone

        class datetime:
            @staticmethod
            def now(tz=None):
                instant = real.datetime(2026, 12, 9, 3, 17, 5, 250000, tzinfo=real.timezone.utc)
                return instant if tz is not None else instant.replace(tzinfo=None, hour=14)   # a local clock

    monkeypatch.setattr(db_backup, 'dt', Clock)
    _marker(tmp_path / RESTORE_MARKER)

    record = acknowledge_restore_marker(tmp_path, 'reviewed')

    assert record['acknowledged_at'] == '2026-12-09T03:17:05.250000+00:00'
    name = Path(record['path']).name
    assert re.fullmatch(re.escape(ACKNOWLEDGED_MARKER_PREFIX) + r'20261209T031705Z_[0-9a-f]{8}\.json', name), name
    assert json.loads(Path(record['path']).read_text())['acknowledged_at'] == record['acknowledged_at']


@pytest.mark.parametrize('reason', ['', '   ', None, 5])
def test_an_acknowledgment_without_a_reason_changes_nothing(tmp_path, reason):
    _marker(tmp_path / RESTORE_MARKER)

    with pytest.raises(ValueError, match='^acknowledging the restore marker requires a non-empty reason$'):
        acknowledge_restore_marker(tmp_path, reason)

    assert (tmp_path / RESTORE_MARKER).exists() and _acknowledged(tmp_path) == []


# ── a power cut ──────────────────────────────────────────────────────────────
#
# The crash points above are those of a process that dies: what it wrote is
# still there. When the machine dies, only what was synced is. A name in the
# directory whose content never reached the disk comes back empty or not at
# all, and a removal that was not synced comes back undone. So the ORDER of
# the syncs is part of the two rules: content before its name, a name before
# what depends on it. Each sync below can be deleted from the code without any
# other test noticing.

def _identity(file) -> tuple:
    """The file or directory itself, whatever it is called (a descriptor or a path)."""
    status = os.fstat(file) if isinstance(file, int) else os.stat(file)
    return status.st_dev, status.st_ino


@pytest.fixture
def to_disk(monkeypatch):
    """Every sync (of which file or directory), rename, link and removal made
    on this thread, in order."""
    events, me = [], threading.current_thread()
    real = {name: getattr(os, name) for name in ('fsync', 'replace', 'link', 'unlink')}

    def fsync(descriptor):
        if threading.current_thread() is me:
            events.append(('sync', _identity(descriptor)))
        return real['fsync'](descriptor)

    def replace(source, destination, *args, **kwargs):
        if threading.current_thread() is me:
            events.append(('named', _identity(source), Path(destination).name))
        return real['replace'](source, destination, *args, **kwargs)

    def link(source, destination, *args, **kwargs):
        if threading.current_thread() is me:
            events.append(('named', _identity(source), Path(destination).name))
        return real['link'](source, destination, *args, **kwargs)

    def unlink(path, *args, **kwargs):
        if threading.current_thread() is me:
            events.append(('removed', Path(path).name))
        return real['unlink'](path, *args, **kwargs)

    for name, replacement in (('fsync', fsync), ('replace', replace), ('link', link), ('unlink', unlink)):
        monkeypatch.setattr(os, name, replacement)
    return events


def _named(events, name) -> int:
    return next(index for index, event in enumerate(events) if event[0] == 'named' and event[2] == name)


def test_what_a_restore_publishes_is_on_disk_before_it_has_a_name(snapshot, tmp_path, to_disk):
    """The marker - its content, then its name - before the first database
    appears; every database's content before its name; and the names
    themselves before the restore says it is done."""
    directory, _ = snapshot
    target = tmp_path / 'data'
    target.mkdir()
    directory_synced = ('sync', _identity(target))
    to_disk.clear()

    restore_snapshot(directory, target)

    events = list(to_disk)
    marker, published = _named(events, RESTORE_MARKER), [_named(events, name) for name in DATABASES]
    assert marker < published[0] and published == sorted(published)
    assert ('sync', events[marker][1]) in events[:marker], 'the marker got its name before its content was synced'
    assert directory_synced in events[marker:published[0]], (
        'a database was published before the marker\'s name was on disk')
    for index, name in zip(published, DATABASES):
        assert ('sync', events[index][1]) in events[:index], f'{name} got its name before its content was synced'
    assert directory_synced in events[published[-1]:], 'the restore returned before the names it published were on disk'


def test_an_acknowledgment_is_on_disk_before_the_marker_goes_and_so_is_the_removal_before_it_returns(tmp_path,
                                                                                                 to_disk):
    """Otherwise a power cut leaves opens re-enabled with no record - or the
    marker back, and an operator who was told it was cleared."""
    _marker(tmp_path / RESTORE_MARKER)
    directory_synced = ('sync', _identity(tmp_path))
    to_disk.clear()

    record = acknowledge_restore_marker(tmp_path, 'reviewed positions and orders against IB')

    events = list(to_disk)
    recorded, removed = _named(events, Path(record['path']).name), events.index(('removed', RESTORE_MARKER))
    assert recorded < removed
    assert ('sync', events[recorded][1]) in events[:recorded], 'the record got its name before its content was synced'
    assert directory_synced in events[recorded:removed], 'the marker was removed before the record\'s name was on disk'
    assert directory_synced in events[removed:], 'the acknowledgment returned before the removal was on disk'
