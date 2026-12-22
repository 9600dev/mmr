"""What the nightly backup reports, keeps, and writes - above `run_backup`'s core.

The recovery points of the trading database are made by one cron job
(`mmr data backup --keep 7`, 22:17 New York) and, with the stack down, by the
same module run as a bare script from docker.sh. Whether last night's snapshot
exists is known to the operator from one thing: the exit status pycron
records. And what a lost volume is seeded from is whatever `backups/latest`
points at.

None of that had a test (gap G115 / X06-D16, D17, D06, D08): the handler
exiting 0 for an incomplete snapshot in both output modes, the offline tool
always exiting 0, snapshots written INSIDE the data directory, a partial
snapshot taking a retention slot, a database that appears during the run
still reported complete, and a journal copy that fails its integrity check
accepted - each passed 217 to 278 tests.

Below the handler, the same file pins what the handler's answer rests on:
which directories count as recovery points (each way a snapshot can fail to be
whole, one at a time), what the two copy functions do when the source is held,
damaged, missing or slow, and the module run as the offline tool.

Was pinned as strict expected failures here and is fixed (decision 52 b):
  * BUG-109 - a snapshot that did not complete was never removed: every failing
    night left one more directory holding a full copy of every database that
    did copy. A run that completes removes the incomplete automatic snapshots
    older than itself, a run that fails keeps the newest `keep`; and a run
    whose directory was removed under it no longer reports complete.

Was pinned that way here and is fixed (the handler refuses what the stores
refuse; tests/test_backup_refuses_host_shadow.py has every way the command
reaches the handler, and tests/test_backup_under_host_db_override.py the part
that is the owner's):
  * BUG-108 - on a Docker host the data directory is a shadow of the container
    volume. The stores refuse to open a database there; the backup handler
    did not, so a host-side run snapshotted the HOST database, moved `latest`
    to it and pruned a real recovery point.

Fixed with its tests written first (seen failing on the tree before it):
  * BUG-377 - a complete automatic snapshot that `latest` could not be moved
    to ended 0 with the line "latest → <backups>/latest", in the handler and
    in the offline tool. It ends 1 and says which snapshot `latest` still
    names. The --name half (a named backup prints that line too) is pinned
    as a strict expected failure and handed back: two landed tests of
    decision 52 require the line for --name.
  * BUG-378 - with no database path configured the handler, in text mode,
    printed that there is nothing to back up and ended 0. It reports through
    the helper `data compact` uses: exit status 1.
"""
import argparse
import ast
import datetime as dt
import json
import logging
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import duckdb
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from trader import mmr_cli as cli
from trader.common import logging_helper
from trader.container import Container
from trader.data import db_backup
from trader.data.db_backup import MANIFEST, backup_sqlite_database, restore_snapshot, run_backup
from trader.data.duckdb_store import SHADOWED_DB_MARKER, DuckDBConnection, ShadowedDatabaseError

def _database(path: Path, label: str = 'live'):
    con = duckdb.connect(str(path))
    con.execute('CREATE TABLE origin (label VARCHAR)')
    con.execute('INSERT INTO origin VALUES (?)', [label])
    con.close()


def _label(path: Path) -> str:
    con = duckdb.connect(str(path), read_only=True)
    try:
        return con.execute('SELECT label FROM origin').fetchone()[0]
    finally:
        con.close()


def _journal(path: Path):
    con = sqlite3.connect(path)
    con.execute('CREATE TABLE intents (id TEXT PRIMARY KEY, payload TEXT)')
    con.executemany('INSERT INTO intents VALUES (?, ?)', [(f'intent-{i:05d}', 'x' * 200) for i in range(2000)])
    con.commit()
    page_size = con.execute('PRAGMA page_size').fetchone()[0]
    con.close()
    return page_size


def _damage_a_page(path: Path, page_size: int):
    """Garbage over one b-tree page: the file still opens and still copies."""
    with path.open('r+b') as handle:
        handle.seek(page_size)
        handle.write(b'\xde\xad\xbe\xef' * 64)


def _tree(directory: Path) -> dict:
    """Every file under `directory` with its size - to say 'nothing changed'."""
    return {str(path.relative_to(directory)): path.stat().st_size
            for path in sorted(directory.rglob('*')) if path.is_file()}


# ── the handler pycron runs ──────────────────────────────────────────────────

class Install:
    """`<root>/data` with the trading databases, laid out as an install is:
    backups go to the sibling `<root>/backups`."""

    def __init__(self, root: Path, monkeypatch, capsys):
        self.root, self.data, self.backups = root, root / 'data', root / 'backups'
        self.data.mkdir()
        self._capsys = capsys
        monkeypatch.setattr(Container, 'instance', classmethod(
            lambda cls: SimpleNamespace(config=lambda: {'duckdb_path': str(self.data / 'mmr.duckdb')})))
        monkeypatch.setattr(cli, '_exit_code', 0)
        self._monkeypatch = monkeypatch

    def backup(self, *, json_mode=True, **flags):
        """Run the real handler; returns (exit status, stdout). None = it returned."""
        self._monkeypatch.setattr(cli, '_json_mode', json_mode)
        arguments = {'keep': 7, 'name': None}
        arguments.update(flags)
        # as the CLI entry point does: no log record reaches a handler, so stdout is the document only
        restore_logging = logging_helper.command_line_logging('data')
        try:
            try:
                cli._handle_data_backup(argparse.Namespace(**arguments))
                status = None
            except SystemExit as ex:
                status = ex.code
        finally:
            restore_logging()
        return status, self._capsys.readouterr().out

    def snapshots(self):
        if not self.backups.exists():
            return []
        return sorted(path.name for path in self.backups.iterdir() if path.is_dir() and not path.is_symlink())

    def latest(self):
        link = self.backups / 'latest'
        return link.resolve().name if link.is_symlink() else None


@pytest.fixture
def install(tmp_path, monkeypatch, capsys):
    return Install(tmp_path, monkeypatch, capsys)


@pytest.mark.parametrize('json_mode', [True, False])
def test_a_complete_snapshot_exits_zero_and_becomes_the_latest_recovery_point(install, json_mode):
    _database(install.data / 'mmr.duckdb')
    _database(install.data / 'mmr_history.duckdb', 'history')
    _journal(install.data / 'mmr.duckdb.execution.sqlite3')

    status, output = install.backup(json_mode=json_mode)

    assert status is None, f'a complete snapshot exited {status}'
    snapshot, = install.snapshots()
    assert snapshot.endswith('_clean') and install.latest() == snapshot
    assert sorted(path.name for path in (install.backups / snapshot).iterdir()) == [
        'config', 'manifest.json', 'mmr.duckdb', 'mmr.duckdb.execution.sqlite3', 'mmr_history.duckdb']
    if json_mode:
        document = json.loads(output)
        assert document['title'] == 'DB Backup' and document['data']['complete'] is True
        assert document['data']['dir'] == str(install.backups / snapshot)
    else:
        assert 'mmr_history.duckdb' in output and 'INCOMPLETE' not in output


@pytest.mark.parametrize('json_mode', [True, False])
def test_a_snapshot_with_one_database_that_could_not_be_copied_exits_non_zero(install, json_mode):
    _database(install.data / 'mmr.duckdb')
    (install.data / 'mmr_history.duckdb').write_bytes(b'not a duckdb file at all' * 50)

    status, output = install.backup(json_mode=json_mode)

    assert status == 1, 'pycron would record last night as backed up'
    assert install.latest() is None, 'an incomplete snapshot became the recovery point'
    if json_mode:
        document = json.loads(output)
        assert document['data']['complete'] is False
        assert {item['db']: item['ok'] for item in document['data']['databases']} == {
            'mmr.duckdb': True, 'mmr_history.duckdb': False}
    else:
        assert 'INCOMPLETE' in output and 'mmr_history.duckdb' in output


@pytest.mark.parametrize('json_mode', [True, False])
def test_a_journal_whose_copy_fails_its_integrity_check_is_an_incomplete_snapshot(install, json_mode):
    """The copy 'verifies wrong': SQLite's backup copies a damaged page as it
    is, and only the check on the copy sees it."""
    _database(install.data / 'mmr.duckdb')
    journal = install.data / 'mmr.duckdb.execution.sqlite3'
    _damage_a_page(journal, _journal(journal))

    status, output = install.backup(json_mode=json_mode)

    assert status == 1 and install.latest() is None
    snapshot, = install.snapshots()
    assert not (install.backups / snapshot / journal.name).exists(), 'a copy that failed its check was kept'
    if json_mode:
        failed, = [item for item in json.loads(output)['data']['databases'] if not item['ok']]
        assert failed['db'] == journal.name and 'quick_check' in failed['error']


@pytest.mark.parametrize('json_mode', [True, False])
def test_a_data_directory_without_any_database_is_not_a_successful_backup(install, json_mode):
    (install.data / 'notes.txt').write_text('not a database')

    status, _ = install.backup(json_mode=json_mode)

    assert status == 1 and install.latest() is None


def test_the_backup_changes_nothing_in_the_data_directory_and_writes_only_beside_it(install):
    """`data/` is the container volume; `backups/` is the host mount that
    survives it. A snapshot written into the volume is lost with the volume -
    and would be picked up as a database by the next backup."""
    _database(install.data / 'mmr.duckdb')
    _journal(install.data / 'mmr.duckdb.execution.sqlite3')
    (install.data / 'targets').mkdir()
    (install.data / 'targets' / 'sleeve.json').write_text('{}')
    before = _tree(install.data)

    assert install.backup()[0] is None
    assert install.backup(name='before_upgrade')[0] is None

    assert _tree(install.data) == before, 'the backup wrote into, or changed, the data directory'
    assert sorted(path.name for path in install.root.iterdir()) == ['backups', 'data']
    assert 'before_upgrade' in install.snapshots()


def test_keep_and_name_reach_the_backup(install, monkeypatch):
    _database(install.data / 'mmr.duckdb')
    _ticking_clock(monkeypatch)                    # snapshot names are stamps: their order must not be the real clock's
    for _ in range(3):
        assert install.backup(keep=2)[0] is None
    automatic = install.snapshots()
    assert len(automatic) == 2 and install.latest() == automatic[-1]

    assert install.backup(name='milestone', keep=1)[0] is None

    assert sorted(install.snapshots()) == sorted(automatic + ['milestone']), 'a named backup pruned automatic ones'
    assert install.latest() == automatic[-1], 'a named backup is never the automatic recovery point'
    assert json.loads((install.backups / 'milestone' / MANIFEST).read_text())['manual'] is True


def test_the_handler_defaults_are_those_of_the_command_line(install, monkeypatch):
    _database(install.data / 'mmr.duckdb')
    seen = {}
    real = db_backup.run_backup
    monkeypatch.setattr(db_backup, 'run_backup', lambda *args, **kwargs: seen.update(kwargs) or real(*args, **kwargs))
    monkeypatch.setattr(cli, '_json_mode', True)

    cli._handle_data_backup(argparse.Namespace())            # no flags at all

    from trader.container import MMR_CONFIG_DIR
    assert seen == {'keep': 7, 'name': None, 'config_dir': MMR_CONFIG_DIR}
    parsed = cli.build_parser().parse_args(['data', 'backup'])
    assert (parsed.keep, parsed.name) == (7, None)


# ── BUG-377: a complete snapshot that did not become the recovery point ──────

def _words(text: str) -> str:
    """Rich breaks a long line where it likes; the words are what is compared."""
    return ''.join(text.split())


def _exit_status(status):
    """What the process ends with: the code of a SystemExit, or - the handler
    having returned - the exit code it recorded for `main()` to end with."""
    return status if status is not None else cli._exit_code


def _latest_cannot_be_moved(monkeypatch):
    """The rename that puts the new `latest` link in place fails, as on a
    directory entry that cannot be replaced. Everything before it - the copies,
    the manifest - is done; the link still names what it named."""
    real = db_backup.os.replace

    def replace(source, destination, *args, **kwargs):
        if Path(destination).name == 'latest':
            raise PermissionError('read-only directory entry')
        return real(source, destination, *args, **kwargs)

    monkeypatch.setattr(db_backup.os, 'replace', replace)


@pytest.fixture
def the_night_latest_did_not_move(install, monkeypatch):
    """One good night (`latest` names it), then the move of `latest` fails."""
    _database(install.data / 'mmr.duckdb')
    _ticking_clock(monkeypatch)
    assert install.backup(keep=1)[0] is None and cli._exit_code == 0
    previous, = install.snapshots()
    _latest_cannot_be_moved(monkeypatch)
    return SimpleNamespace(install=install, previous=previous)


@pytest.mark.parametrize('json_mode', [True, False])
def test_a_complete_snapshot_that_latest_was_not_moved_to_ends_non_zero_and_says_what_latest_still_names(
        the_night_latest_did_not_move, json_mode):
    """BUG-377. The snapshot is whole, the link still names LAST night's, and
    nothing was pruned: an empty volume would be seeded from the older one.
    The night ended 0 with the line "latest → <backups>/latest"."""
    install, previous = the_night_latest_did_not_move.install, the_night_latest_did_not_move.previous

    status, output = install.backup(json_mode=json_mode, keep=1)

    assert _exit_status(status) == 1, 'pycron records the night as backed up'
    written, = [name for name in install.snapshots() if name != previous]
    assert install.latest() == previous, 'the fixture: the link was not moved'
    assert (install.backups / previous).is_dir(), 'the snapshot `latest` names was pruned'
    if json_mode:
        document = json.loads(output)                                   # the same document as a healthy run's
        assert document['title'] == 'DB Backup' and sorted(document) == ['data', 'title']
        assert document['data']['complete'] is True and document['data']['latest_updated'] is False
        assert document['data']['pruned'] == [] and document['data']['dir'] == str(install.backups / written)
    else:
        said = _words(output)
        assert 'latest→' not in said and 'latest->' not in said, 'a line that reads as if the link had moved'
        assert _words(f'DB backup → {install.backups / written}') in said, 'the snapshot WAS written'
        assert _words(f'{install.backups}/latest still points at {previous}') in said
        assert _words('Nothing was pruned') in said
        assert 'INCOMPLETE' not in output, 'the snapshot is complete: it can be restored by name'


@pytest.mark.parametrize('json_mode', [True, False])
def test_the_first_snapshot_ever_that_latest_was_not_moved_to_says_there_is_no_latest(install, monkeypatch,
                                                                                    json_mode):
    """No earlier night: there is no link at all, and an empty volume would be
    seeded from nothing."""
    _database(install.data / 'mmr.duckdb')
    _latest_cannot_be_moved(monkeypatch)

    status, output = install.backup(json_mode=json_mode)

    assert _exit_status(status) == 1 and install.latest() is None
    snapshot, = install.snapshots()
    if json_mode:
        assert json.loads(output)['data']['latest_updated'] is False
    else:
        said = _words(output)
        assert 'latest→' not in said and _words(f'there is no {install.backups}/latest') in said
        assert snapshot in said


@pytest.mark.parametrize('json_mode', [True, False])
def test_a_night_latest_did_not_move_does_not_end_the_operators_interactive_session(
        the_night_latest_did_not_move, monkeypatch, json_mode):
    """U16's rule for this handler: typed in the REPL, a failure is said and
    recorded - a SystemExit out of a handler ends the session."""
    monkeypatch.setattr(cli, '_interactive', True)

    status, output = the_night_latest_did_not_move.install.backup(json_mode=json_mode, keep=1)

    assert status is None, f'the handler raised SystemExit({status}) inside the REPL'
    assert cli._exit_code == 1
    if not json_mode:
        assert _words(f'still points at {the_night_latest_did_not_move.previous}') in _words(output)


@pytest.mark.parametrize('json_mode', [True, False])
def test_a_healthy_night_still_ends_zero_with_the_line_that_says_where_latest_is(install, monkeypatch, json_mode):
    """Control: the link moved in this run, so the line is true."""
    _database(install.data / 'mmr.duckdb')
    _ticking_clock(monkeypatch)
    assert install.backup(keep=1)[0] is None

    status, output = install.backup(json_mode=json_mode, keep=1)

    snapshot, = install.snapshots()                       # last night's was pruned
    assert _exit_status(status) == 0 and install.latest() == snapshot
    if json_mode:
        data = json.loads(output)['data']
        assert data['latest_updated'] is True and len(data['pruned']) == 1
    else:
        said = _words(output)
        assert _words(f'latest → {install.backups}/latest') in said and 'stillpointsat' not in said


@pytest.mark.parametrize('json_mode', [True, False])
def test_a_named_backup_ends_zero_although_latest_is_where_it_was(the_night_latest_did_not_move, json_mode):
    """Control: a named backup never moves `latest` (`latest_updated` is false
    by design), so that is no failure - also on a night the link could not
    have been moved."""
    install, previous = the_night_latest_did_not_move.install, the_night_latest_did_not_move.previous

    status, output = install.backup(json_mode=json_mode, name='before_upgrade')

    assert _exit_status(status) == 0 and install.latest() == previous
    assert sorted(install.snapshots()) == sorted([previous, 'before_upgrade'])
    if json_mode:
        data = json.loads(output)['data']
        assert data['complete'] is True and data['latest_updated'] is False
    else:
        assert 'stillpointsat' not in _words(output) and 'INCOMPLETE' not in output


BUG_377_NAMED = ('BUG-377, the --name half - handed back, not built: a named backup still prints "latest → '
                 '<backups>/latest", a line that reads as if the link had moved. Two landed tests of decision 52 '
                 '(tests/test_backup_under_host_db_override.py::test_the_text_says_the_directory_and_that_what_an_'
                 'empty_volume_is_seeded_from_was_not_touched[named] and ::test_which_directory_is_written_for_'
                 'every_marker_override_kind_and_output[... named, text]) require that line for --name')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_377_NAMED)
def test_a_named_backup_says_latest_is_unchanged_and_prints_no_line_that_reads_as_if_it_had_moved(install,
                                                                                                monkeypatch):
    _database(install.data / 'mmr.duckdb')
    _ticking_clock(monkeypatch)
    assert install.backup(keep=1)[0] is None
    automatic, = install.snapshots()

    status, output = install.backup(json_mode=False, name='before_upgrade')

    assert _exit_status(status) == 0 and install.latest() == automatic
    said = _words(output)
    assert 'latest→' not in said, 'a named backup never moves `latest`'
    assert 'unchanged' in said


@pytest.mark.parametrize('link, says', [
    ('names last night', '{backups}/latest still points at 2026-12-01T03-17-00_clean'),
    ('absent', 'there is no {backups}/latest'),
    ('a directory', '{backups}/latest is not a link'),
])
def test_what_is_said_about_latest_is_read_off_the_disk(tmp_path, link, says):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    if link == 'names last night':
        assert _nightly(data, backups, 1)['latest_updated']
    elif link == 'a directory':
        (backups / 'latest').mkdir(parents=True)                # a real cause: a link copied as a directory
        (backups / 'latest' / 'mmr.duckdb').write_text('x')
    tonight = backups / '2026-12-02T03-17-00_clean'
    summary = {'complete': True, 'latest_updated': False, 'dir': str(tonight), 'pruned': []}

    said = db_backup.latest_not_moved(summary, backups, None)

    assert says.format(backups=backups) in said and str(tonight) in said and 'Nothing was pruned' in said
    assert '→' not in said and '->' not in said
    assert db_backup.latest_not_moved(summary, backups, 'milestone') is None, 'a named backup never moves it'
    assert db_backup.latest_not_moved({**summary, 'latest_updated': True}, backups, None) is None
    assert db_backup.latest_not_moved({**summary, 'complete': False}, backups, None) is None, (
        'an incomplete snapshot is reported as incomplete, by the branch that always did')


def test_latest_as_a_directory_is_a_real_night_on_which_the_link_cannot_be_moved(tmp_path):
    """Not only a stand-in for `os.replace`: a `latest` that was copied as a
    directory cannot be replaced by a link, on Linux as on macOS."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    (backups / 'latest').mkdir(parents=True)
    (backups / 'latest' / 'mmr.duckdb').write_text('a copy, not a link')

    summary = _nightly(data, backups, 1)

    assert summary['complete'] is True and summary['latest_updated'] is False
    assert f'{backups}/latest is not a link' in db_backup.latest_not_moved(summary, backups, None)


# ── BUG-378: no database path configured ─────────────────────────────────────

UNCONFIGURED = {'no key': {}, 'an empty value': {'duckdb_path': ''}, 'null': {'duckdb_path': None}}


@pytest.mark.parametrize('json_mode', [True, False])
@pytest.mark.parametrize('how', sorted(UNCONFIGURED))
def test_an_unconfigured_database_path_is_a_failed_backup_not_exit_status_zero(install, monkeypatch, how, json_mode):
    """BUG-378. A trader.yaml that has lost its `duckdb_path` line: the nightly
    job - which runs in text mode - backed up nothing, said so with a bare
    print, and ended 0, every night. `data compact` always ended 1 on the
    same branch. (With --json the exit status was 1 before the repair as
    well: a `success: false` document records it as it is serialised. Those
    cases are controls; the test that stood here pinned only that the handler
    returns, as "today's behaviour, not a requirement".)"""
    monkeypatch.setattr(Container, 'instance', classmethod(
        lambda cls: SimpleNamespace(config=lambda: UNCONFIGURED[how])))

    status, output = install.backup(json_mode=json_mode)

    assert _exit_status(status) == 1, 'pycron records a night with no backup as backed up'
    if json_mode:
        assert json.loads(output) == {'success': False, 'message': 'duckdb_path not configured — nothing to back up'}
    else:
        assert _words(output) == _words('duckdb_path not configured — nothing to back up')
    assert not install.backups.exists(), 'something was created under the backup directory'
    assert sorted(path.name for path in install.root.iterdir()) == ['data']


@pytest.mark.parametrize('json_mode', [True, False])
def test_an_unconfigured_database_path_does_not_end_the_operators_interactive_session(install, monkeypatch,
                                                                                    json_mode):
    """U16's rule for this handler: the failure is recorded, never raised."""
    monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(config=lambda: {})))
    monkeypatch.setattr(cli, '_interactive', True)

    status, output = install.backup(json_mode=json_mode)

    assert status is None, f'the handler raised SystemExit({status}) inside the REPL'
    assert cli._exit_code == 1 and 'nothing to back up' in output


def test_the_backup_and_the_compaction_report_an_unconfigured_path_the_same_way(install, monkeypatch, capsys):
    """The twin branch of `data compact` is the reference: one document shape,
    one exit status."""
    monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(config=lambda: {})))
    monkeypatch.setattr(cli, '_json_mode', True)

    cli._handle_data_compact(argparse.Namespace(db=None, apply=False, discard_old=False))
    compact, compact_status = json.loads(capsys.readouterr().out), cli._exit_code
    monkeypatch.setattr(cli, '_exit_code', 0)
    status, output = install.backup()

    backup = json.loads(output)
    assert (compact_status, _exit_status(status)) == (1, 1)
    assert sorted(compact) == sorted(backup) == ['message', 'success'] and compact['success'] is backup['success']


# ── BUG-108: the host's shadow of the container volume ───────────────────────

@pytest.fixture
def docker_host(install):
    """A Docker host: `data/` carries the marker docker.sh writes and a
    host-side database; `backups/` holds the container volume's seven nightly
    recovery points."""
    volume = install.root / 'container-volume'
    volume.mkdir()
    _database(volume / 'mmr.duckdb', 'the live trading database (container volume)')
    for day in range(1, 8):
        assert run_backup(volume, install.backups, keep=7, timestamp=f'2026-12-0{day}T03-17-00')['complete']
    (install.data / SHADOWED_DB_MARKER).write_text('written by docker.sh up()')
    _database(install.data / 'mmr.duckdb', 'a host-side database (not the live book)')
    return install


def test_the_stores_refuse_the_directory_the_backup_handler_reads(docker_host, monkeypatch):
    monkeypatch.delenv('MMR_ALLOW_HOST_DB', raising=False)
    with pytest.raises(ShadowedDatabaseError):
        DuckDBConnection(str(docker_host.data / 'mmr.duckdb'))


def test_a_backup_run_on_the_hosts_shadow_directory_does_not_replace_the_volumes_recovery_points(docker_host,
                                                                                               monkeypatch):
    """What the proxy leaves to the handler when the container is down or
    MMR_NO_CONTAINER_PROXY=1 is set."""
    monkeypatch.delenv('MMR_ALLOW_HOST_DB', raising=False)
    before = docker_host.snapshots()
    assert len(before) == 7 and docker_host.latest() == '2026-12-07T03-17-00_clean'

    status, _ = docker_host.backup()

    seeded_from = _label(docker_host.backups / 'latest' / 'mmr.duckdb')
    assert seeded_from == 'the live trading database (container volume)', (
        f'an empty volume would now be seeded from: {seeded_from}')
    assert [name for name in before if name not in docker_host.snapshots()] == [], 'a recovery point was pruned'
    assert status == 1 or cli._exit_code == 1, 'refusing the shadow directory must not look like a backup that ran'


# ── what a backup keeps ──────────────────────────────────────────────────────

def _nightly(data, backups, day, **kwargs):
    return run_backup(data, backups, timestamp=f'2026-12-{day:02d}T03-17-00', **kwargs)


def _restorable(snapshot: Path, target: Path) -> bool:
    try:
        restore_snapshot(snapshot, target)
        return True
    except ValueError:
        return False


def test_a_night_that_failed_does_not_cost_a_complete_recovery_point(tmp_path):
    """complete, partial, complete with --keep 2: both complete ones remain.
    (Counted for retention, the partial one evicts the first.)"""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    first = _nightly(data, backups, 1, keep=2)
    (data / 'mmr_history.duckdb').write_bytes(b'unreadable tonight')
    partial = _nightly(data, backups, 2, keep=2)
    (data / 'mmr_history.duckdb').unlink()
    third = _nightly(data, backups, 3, keep=2)

    assert (first['complete'], partial['complete'], third['complete']) == (True, False, True)
    assert Path(first['dir']).is_dir() and Path(third['dir']).is_dir(), 'a complete recovery point was evicted'
    assert third['pruned'] == []
    assert (backups / 'latest').resolve() == Path(third['dir'])


def test_latest_always_names_a_snapshot_that_can_be_restored(tmp_path):
    """Whatever order the runs come in: a lost volume is seeded from `latest`,
    so it must never be the failed night."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    good = _nightly(data, backups, 2, keep=3)
    (data / 'mmr_history.duckdb').write_bytes(b'unreadable tonight')
    failed = _nightly(data, backups, 3, keep=3)
    (data / 'mmr_history.duckdb').unlink()
    backdated = _nightly(data, backups, 1, keep=3)           # an operator's --timestamp override

    assert backdated['complete'] and not failed['complete']
    assert (backups / 'latest').resolve() == Path(good['dir']), 'latest points at the night that failed'
    assert _restorable(backups / 'latest', tmp_path / 'volume')
    assert not _restorable(Path(failed['dir']), tmp_path / 'other')


@pytest.mark.parametrize('change', ['appears', 'disappears'])
def test_a_database_that_appears_or_disappears_during_the_run_makes_the_snapshot_incomplete(tmp_path, monkeypatch,
                                                                                          change):
    """The snapshot is of the directory as it was listed at the start. If the
    set of databases changed meanwhile it is not a snapshot of anything."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    _database(data / 'mmr_history.duckdb', 'history')
    earlier = _nightly(data, backups, 1)
    real = db_backup.backup_database

    def copy(source, destination, *args, **kwargs):
        size = real(source, destination, *args, **kwargs)
        if Path(source).name == 'mmr.duckdb':
            if change == 'appears':
                _database(data / 'sweeps.duckdb', 'created while the backup ran')
            else:
                (data / 'mmr_history.duckdb').rename(data / 'mmr_history.duckdb.gone')
        return size

    monkeypatch.setattr(db_backup, 'backup_database', copy)
    summary = _nightly(data, backups, 2)

    manifest = json.loads(Path(summary['manifest']).read_text())
    assert summary['complete'] is False and manifest['complete'] is False
    assert manifest['inventory_stable'] is False
    assert summary['latest_updated'] is False and (backups / 'latest').resolve() == Path(earlier['dir'])
    assert not _restorable(Path(summary['manifest']).parent, tmp_path / 'volume')


def _ticking_clock(monkeypatch) -> list:
    """The module's clock, injected: each reading is one second after the one
    before. A reading taken without a time zone is another hour - what a local
    clock would say - so a stamp taken from it shows. Returns the UTC readings
    as they are taken."""
    real = db_backup.dt
    start = real.datetime(2026, 12, 9, 3, 17, 5, 250000, tzinfo=real.timezone.utc)
    readings: list = []

    class Clock:
        timezone = real.timezone

        class datetime:
            @staticmethod
            def now(tz=None):
                instant = start + real.timedelta(seconds=len(readings))
                readings.append(instant)
                return instant if tz is not None else instant.replace(tzinfo=None, hour=14)

    monkeypatch.setattr(db_backup, 'dt', Clock)
    return readings


def test_the_manifest_says_what_was_copied_when_and_that_reconciliation_is_required(tmp_path, monkeypatch):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    _journal(data / 'mmr.duckdb.execution.sqlite3')
    readings = _ticking_clock(monkeypatch)

    summary = _nightly(data, backups, 1)

    manifest = json.loads(Path(summary['manifest']).read_text())
    assert manifest['version'] == 1 and manifest['snapshot_id'] == '2026-12-01T03-17-00_clean'
    assert manifest['complete'] is True and manifest['inventory_stable'] is True and manifest['manual'] is False
    assert manifest['broker_reconciliation_required'] is True and manifest['consistency'] == 'per_database'
    # In the order they were copied: the execution journal before the trading database (BUG-81).
    assert [(item['db'], item['engine'], item['ok']) for item in manifest['databases']] == [
        ('mmr.duckdb.execution.sqlite3', 'sqlite', True), ('mmr.duckdb', 'duckdb', True)]
    stamps = [manifest['started_at']]
    for item in manifest['databases']:
        copy = Path(summary['dir']) / item['db']
        assert item['bytes'] == copy.stat().st_size and item['sha256'] == db_backup._sha256(copy)
        stamps += [item['started_at'], item['completed_at']]
    stamps.append(manifest['completed_at'])
    # The interval the operator reconciles against the broker's records. The
    # stamps are readings of the injected clock, in UTC, so their order is the
    # order they were taken in: the manifest's first, each copy's own interval
    # after the one before, the manifest's end after the last copy.
    assert manifest['started_at'] == readings[0].isoformat() == '2026-12-09T03:17:05.250000+00:00'
    assert set(stamps) <= {instant.isoformat() for instant in readings}
    assert all(earlier < later for earlier, later in zip(stamps, stamps[1:])), stamps
    assert summary['databases'] == manifest['databases'] and summary['ok'] and summary['kept'] == 7


def test_a_damaged_journal_page_is_caught_by_the_check_on_the_copy(tmp_path):
    source = tmp_path / 'mmr.duckdb.execution.sqlite3'
    page_size = _journal(source)
    assert backup_sqlite_database(str(source), str(tmp_path / 'good.sqlite3')) > 0
    _damage_a_page(source, page_size)

    with pytest.raises(RuntimeError, match='failed quick_check: mmr.duckdb.execution.sqlite3'):
        backup_sqlite_database(str(source), str(tmp_path / 'snapshot.sqlite3'))

    assert not (tmp_path / 'snapshot.sqlite3').exists(), 'a copy that failed its check was published'
    assert sorted(path.name for path in tmp_path.iterdir()) == ['good.sqlite3', source.name], 'staging was left behind'


def test_a_journal_is_never_copied_onto_itself(tmp_path):
    source = tmp_path / 'mmr.duckdb.execution.sqlite3'
    _journal(source)
    before = source.read_bytes()

    with pytest.raises(ValueError, match='differ'):
        backup_sqlite_database(str(source), str(source))
    with pytest.raises(ValueError, match='differ'):
        backup_sqlite_database(str(source), str(tmp_path / 'sub' / '..' / source.name))

    assert source.read_bytes() == before


@pytest.mark.parametrize('engine', ['duckdb', 'sqlite'])
def test_a_copy_onto_its_own_source_is_refused_in_these_words_and_the_source_is_untouched(tmp_path, engine):
    """Both engines' copies remove or replace what is at the destination
    first. The refusal is what the manifest records as that database's error."""
    if engine == 'duckdb':
        source, copy = tmp_path / 'mmr.duckdb', db_backup.backup_database
        _database(source)
    else:
        source, copy = tmp_path / 'mmr.duckdb.execution.sqlite3', backup_sqlite_database
        _journal(source)
    before = source.read_bytes()

    for destination in (source, tmp_path / 'sub' / '..' / source.name):
        with pytest.raises(ValueError) as refusal:
            copy(str(source), str(destination))
        assert str(refusal.value) == 'backup destination must differ from its source'

    assert source.read_bytes() == before and not (tmp_path / 'sub').exists()


@pytest.mark.parametrize('name', ['.', '..', 'a/b', '../outside', ''])
def test_a_snapshot_name_that_is_not_one_directory_name_is_refused_or_ignored(tmp_path, name):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    if name == '':
        assert run_backup(data, backups, name=name, timestamp='2026-12-01')['timestamp'] == '2026-12-01_clean'
        return
    with pytest.raises(ValueError, match='single directory name') as by_name:
        run_backup(data, backups, name=name)
    with pytest.raises(ValueError, match='single directory name') as by_timestamp:
        run_backup(data, backups, timestamp=name)
    assert str(by_name.value) == 'backup name must be a single directory name'
    assert str(by_timestamp.value) == 'backup timestamp must be a single directory name'
    assert not (tmp_path / 'outside').exists() and not backups.exists()


def _interrupted(monkeypatch, data, backups, day) -> Path:
    """A run killed after its first copy - Ctrl-C, the cron job's timeout, a
    host shutdown. It leaves a directory with what had been copied and no
    manifest."""
    real = db_backup.backup_database

    def copy_then_die(source, destination, *args, **kwargs):
        real(source, destination, *args, **kwargs)
        raise KeyboardInterrupt

    with monkeypatch.context() as patched:
        patched.setattr(db_backup, 'backup_database', copy_then_die)
        with pytest.raises(KeyboardInterrupt):
            _nightly(data, backups, day)
    left = backups / f'2026-12-{day:02d}T03-17-00_clean'
    assert left.is_dir() and not (left / MANIFEST).exists() and list(left.iterdir())
    return left


def test_a_run_that_was_interrupted_is_never_the_recovery_point(tmp_path, monkeypatch):
    """Its directory sorts last and holds a database, and still: `latest` does
    not move to it, a restore refuses it, and it takes no retention slot."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    _database(data / 'mmr_history.duckdb', 'history')
    first = _nightly(data, backups, 1, keep=2)
    second = _nightly(data, backups, 2, keep=2)

    left = _interrupted(monkeypatch, data, backups, 9)

    assert (backups / 'latest').resolve() == Path(second['dir'])
    with pytest.raises(FileNotFoundError):
        restore_snapshot(left, tmp_path / 'volume')
    third = _nightly(data, backups, 3, keep=2)
    assert third['complete'] and third['pruned'] == [Path(first['dir']).name]
    assert (backups / 'latest').resolve() == Path(third['dir']), 'latest must be the newest COMPLETE snapshot'
    assert Path(second['dir']).is_dir() and Path(third['dir']).is_dir()


def test_what_an_interrupted_run_left_behind_is_cleared_by_the_backups_that_follow(tmp_path, monkeypatch):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    left = _interrupted(monkeypatch, data, backups, 1)

    for night in (2, 3, 4):
        assert _nightly(data, backups, night, keep=2)['complete']

    assert not left.exists(), f'{left.name} (no manifest, never restorable) is still there after three good nights'


def test_failing_nights_do_not_pile_up_copies_of_the_databases_that_did_copy(tmp_path):
    """Ten nights on which the trading database cannot be read, with --keep 2:
    the history database is copied in full every night. What stays behind must
    be bounded by the retention, not by the number of bad nights."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr_history.duckdb', 'history')
    (data / 'mmr.duckdb').write_bytes(b'unreadable trading database')

    for night in range(1, 11):
        summary = _nightly(data, backups, night, keep=2)
        assert summary['ok'] and not summary['complete']

    left = sorted(path.name for path in backups.iterdir() if path.is_dir())
    assert len(left) <= 2, f'{len(left)} incomplete snapshots kept, each with a full copy of mmr_history.duckdb'


# ── which directories count as recovery points ───────────────────────────────

def _edit_manifest(snapshot: Path, **changes):
    manifest = json.loads((snapshot / MANIFEST).read_text())
    manifest.update(changes)
    (snapshot / MANIFEST).write_text(json.dumps(manifest))


def _edit_first_database(snapshot: Path, **changes):
    manifest = json.loads((snapshot / MANIFEST).read_text())
    manifest['databases'][0].update(changes)
    (snapshot / MANIFEST).write_text(json.dumps(manifest))


def _moved_into_a_subdirectory(snapshot: Path):
    (snapshot / 'sub').mkdir()
    (snapshot / 'mmr.duckdb').rename(snapshot / 'sub' / 'mmr.duckdb')
    _edit_first_database(snapshot, db='sub/mmr.duckdb')


def _replaced_by_a_link(snapshot: Path):
    """The directory entry is a symlink to a whole snapshot kept elsewhere."""
    elsewhere = snapshot.parent.parent / 'elsewhere'
    snapshot.rename(elsewhere)
    snapshot.symlink_to(elsewhere)


def _replaced_by_a_file(snapshot: Path):
    shutil.rmtree(snapshot)
    snapshot.write_text('not a directory')


NOT_WHOLE = {
    'a database file is missing': lambda snapshot: (snapshot / 'mmr.duckdb').unlink(),
    'a database file is shorter than recorded': lambda snapshot: (snapshot / 'mmr.duckdb').write_bytes(b'cut'),
    'the manifest is missing': lambda snapshot: (snapshot / MANIFEST).unlink(),
    'the manifest is not JSON': lambda snapshot: (snapshot / MANIFEST).write_text('{{{ torn'),
    'the manifest is not an object': lambda snapshot: (snapshot / MANIFEST).write_text('[1, 2]'),
    'the manifest says incomplete': lambda snapshot: _edit_manifest(snapshot, complete=False),
    'complete is a word, not true': lambda snapshot: _edit_manifest(snapshot, complete='true'),
    'the manifest lists no database': lambda snapshot: _edit_manifest(snapshot, databases=[]),
    'one copy is marked failed': lambda snapshot: _edit_first_database(snapshot, ok=False),
    'ok is a word, not true': lambda snapshot: _edit_first_database(snapshot, ok='yes'),
    'a database name is not a name': lambda snapshot: _edit_first_database(snapshot, db=5),
    'a database is listed under a path': _moved_into_a_subdirectory,
    'it is a manual snapshot': lambda snapshot: _edit_manifest(snapshot, manual=True),
    'it is a link, not a directory': _replaced_by_a_link,
    'it is a file, not a directory': _replaced_by_a_file,
}


@pytest.mark.parametrize('why', sorted(NOT_WHOLE))
def test_a_directory_that_is_not_a_whole_automatic_snapshot_is_never_latest_and_takes_no_retention_slot(tmp_path,
                                                                                                    why):
    """It has the automatic suffix and sorts last. `latest` is what an empty
    volume is seeded from and --keep is how many recovery points there are:
    neither may count something a restore would refuse."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    first = _nightly(data, backups, 1, keep=2)
    spoiled = Path(_nightly(data, backups, 9, keep=2)['dir'])
    NOT_WHOLE[why](spoiled)

    third = _nightly(data, backups, 3, keep=2)

    assert third['complete'] and third['latest_updated']
    assert (backups / 'latest').resolve() == Path(third['dir']), f'latest is the directory where {why}'
    assert third['pruned'] == [] and Path(first['dir']).is_dir(), (
        f'a whole recovery point was pruned to make room for the directory where {why}')


def test_today_a_whole_snapshot_that_does_not_say_whether_it_was_manual_is_pruned_like_an_automatic_one(tmp_path):
    """A manifest written before the field existed (or by another tool), in a
    directory with the automatic suffix. Today that is an automatic snapshot:
    it holds a retention slot and is deleted in its turn."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    unlabelled = Path(_nightly(data, backups, 1, keep=2)['dir'])
    manifest = json.loads((unlabelled / MANIFEST).read_text())
    del manifest['manual']
    (unlabelled / MANIFEST).write_text(json.dumps(manifest))

    second, third = _nightly(data, backups, 2, keep=2), _nightly(data, backups, 3, keep=2)

    assert second['pruned'] == [] and third['pruned'] == [unlabelled.name]
    assert not unlabelled.exists()


def test_a_recovery_point_that_cannot_be_deleted_does_not_fail_the_backup(tmp_path, monkeypatch, caplog):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    stuck, removable = _nightly(data, backups, 1, keep=5), _nightly(data, backups, 2, keep=5)
    real = db_backup.shutil.rmtree

    def rmtree(path, *args, **kwargs):
        if Path(path) == Path(stuck['dir']):
            raise PermissionError('snapshot directory is read-only')
        return real(path, *args, **kwargs)

    monkeypatch.setattr(db_backup.shutil, 'rmtree', rmtree)
    with caplog.at_level(logging.INFO, logger='trader.data.db_backup'):
        summary = _nightly(data, backups, 3, keep=1)

    assert summary['complete'] and summary['latest_updated']
    assert summary['pruned'] == [Path(removable['dir']).name], 'pruned must list what was really removed'
    assert Path(stuck['dir']).is_dir() and not Path(removable['dir']).exists()
    warning, = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert warning == f'db-backup: prune failed for {stuck["dir"]}: snapshot directory is read-only'
    removed = [record.getMessage() for record in caplog.records
               if record.levelno == logging.INFO and 'pruned' in record.getMessage().lower()]
    assert removed == [f'db-backup: pruned old snapshot {Path(removable["dir"]).name}']


def test_when_latest_cannot_be_moved_nothing_is_pruned_and_the_log_says_why(tmp_path, monkeypatch, caplog):
    """Pruning with `latest` still on the old snapshot could delete the one it
    points at; the failure must be a warning somebody can find."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    first = _nightly(data, backups, 1, keep=1)
    real = db_backup.os.replace

    def replace(source, destination):
        if Path(destination).name == 'latest':
            raise PermissionError('read-only directory entry')
        return real(source, destination)

    monkeypatch.setattr(db_backup.os, 'replace', replace)
    with caplog.at_level(logging.WARNING, logger='trader.data.db_backup'):
        second = _nightly(data, backups, 2, keep=1)

    assert second['complete'] and second['latest_updated'] is False and second['pruned'] == []
    assert (backups / 'latest').resolve() == Path(first['dir']) and Path(first['dir']).is_dir()
    assert sorted(path.name for path in backups.iterdir()) == [
        '2026-12-01T03-17-00_clean', '2026-12-02T03-17-00_clean', 'latest'], 'a temporary link was left behind'
    warning, = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert warning == 'db-backup: latest symlink update failed: read-only directory entry'


def test_an_older_recovery_point_is_deleted_only_after_the_new_latest_is_on_disk(tmp_path, monkeypatch):
    """`latest` is renamed into place and the older snapshots are deleted
    straight after. With no sync between the two, a power cut can keep the
    deletions and lose the rename: `latest` then names a directory that is
    gone, and that is what a lost volume is seeded from."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    first = _nightly(data, backups, 1, keep=1)
    directory = os.stat(backups)
    events = []
    real_fsync, real_replace, real_rmtree = os.fsync, os.replace, shutil.rmtree

    def fsync(descriptor):
        synced = os.fstat(descriptor)
        if (synced.st_dev, synced.st_ino) == (directory.st_dev, directory.st_ino):
            events.append('the backups directory synced')
        return real_fsync(descriptor)

    def replace(source, destination, *args, **kwargs):
        if Path(destination).name == 'latest':
            events.append('latest moved')
        return real_replace(source, destination, *args, **kwargs)

    def rmtree(path, *args, **kwargs):
        if Path(path).parent == backups:
            events.append(f'{Path(path).name} deleted')
        return real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(db_backup.os, 'fsync', fsync)
    monkeypatch.setattr(db_backup.os, 'replace', replace)
    monkeypatch.setattr(db_backup.shutil, 'rmtree', rmtree)

    second = _nightly(data, backups, 2, keep=1)

    assert second['pruned'] == [Path(first['dir']).name] and (backups / 'latest').resolve() == Path(second['dir'])
    assert events == ['latest moved', 'the backups directory synced', f'{Path(first["dir"]).name} deleted'], events


def test_keep_zero_prunes_nothing(tmp_path):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')

    summaries = [_nightly(data, backups, night, keep=0) for night in (1, 2, 3, 4)]

    assert [summary['pruned'] for summary in summaries] == [[], [], [], []]
    assert len([path for path in backups.iterdir() if path.is_dir() and not path.is_symlink()]) == 4
    assert (backups / 'latest').resolve() == Path(summaries[-1]['dir'])


def test_an_automatic_snapshot_is_named_by_the_utc_instant_it_was_taken_at(tmp_path, monkeypatch):
    """Names sort as instants only if they are all on one clock; the manifest's
    interval is what the operator reconciles against the broker's."""
    monkeypatch.setenv('HOME', str(tmp_path))
    (tmp_path / 'data').mkdir()
    _database(tmp_path / 'data' / 'mmr.duckdb')
    readings = _ticking_clock(monkeypatch)

    summary = run_backup('~/data', '~/backups')

    name = summary['timestamp']
    assert Path(summary['dir']) == tmp_path / 'backups' / name and Path(summary['manifest']).parent.name == name
    stamp = dt.datetime.strptime(name, '%Y-%m-%dT%H-%M-%S-%f_clean').replace(tzinfo=dt.timezone.utc)
    manifest = json.loads(Path(summary['manifest']).read_text())
    started, completed = (dt.datetime.fromisoformat(manifest[key]) for key in ('started_at', 'completed_at'))
    assert started.utcoffset() == completed.utcoffset() == dt.timedelta(0)
    # Readings of the injected clock, so their order is the order they were taken in.
    assert stamp in readings, 'the name is not a reading of the UTC clock'
    assert started < stamp < completed
    for item in manifest['databases']:
        assert stamp < dt.datetime.fromisoformat(item['started_at']) < dt.datetime.fromisoformat(
            item['completed_at']) < completed


def test_a_run_that_copied_nothing_names_no_directory(tmp_path):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    (data / 'mmr.duckdb').write_bytes(b'unreadable')

    summary = _nightly(data, backups, 1)

    assert (summary['ok'], summary['complete'], summary['dir']) == (False, False, None)
    assert summary['databases'][0]['ok'] is False and 'not a valid DuckDB' in summary['databases'][0]['error']
    assert 'bytes' not in summary['databases'][0] and 'sha256' not in summary['databases'][0]


def test_a_failed_copy_is_an_error_in_the_log_naming_the_database(tmp_path, caplog):
    """monitor_health and errors.log see ERROR lines; the summary is printed
    once to a cron log nobody reads."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    (data / 'mmr_history.duckdb').write_bytes(b'unreadable')

    with caplog.at_level(logging.INFO, logger='trader.data.db_backup'):
        summary = _nightly(data, backups, 1)

    copied, failed = summary['databases']
    assert (copied['db'], failed['db']) == ('mmr.duckdb', 'mmr_history.duckdb') and failed['error']
    errors = [record.getMessage() for record in caplog.records if record.levelno == logging.ERROR]
    assert errors == [f'db-backup FAILED for mmr_history.duckdb: {failed["error"]}']
    megabytes = round(copied['bytes'] / 1e6)
    assert [record.getMessage() for record in caplog.records if record.levelno == logging.INFO] == [
        f'db-backup: mmr.duckdb → {summary["dir"]}/mmr.duckdb ({megabytes} MB)']


# ── what did not complete is bounded (decision 52 b, BUG-109) ────────────────

def _failing(data, backups, day, **kwargs):
    """A night on which the history database cannot be read: the trading
    database is copied, the manifest says incomplete."""
    (data / 'mmr_history.duckdb').write_bytes(b'unreadable tonight')
    try:
        summary = _nightly(data, backups, day, **kwargs)
    finally:
        (data / 'mmr_history.duckdb').unlink()
    assert summary['ok'] and not summary['complete']
    return summary


def _listing(backups: Path) -> list:
    return sorted(path.name for path in backups.iterdir())


@pytest.mark.parametrize('why', sorted(NOT_WHOLE))
def test_a_completing_run_removes_an_older_directory_that_is_not_whole_only_if_it_is_a_real_one_and_not_manual(
        tmp_path, why):
    """Each way a directory with the automatic suffix can fail to be a whole
    snapshot, placed OLDER by name than a run that completes. It goes exactly
    when it is a real directory whose manifest does not say manual: a link is
    not followed, a file is not a snapshot, a manual backup is the operator's."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    first = _nightly(data, backups, 1, keep=5)
    spoiled = Path(_nightly(data, backups, 2, keep=5)['dir'])
    NOT_WHOLE[why](spoiled)
    stays = why in ('it is a manual snapshot', 'it is a link, not a directory', 'it is a file, not a directory')
    elsewhere = _tree(tmp_path / 'elsewhere') if (tmp_path / 'elsewhere').exists() else None

    third = _nightly(data, backups, 3, keep=5)

    assert third['complete'] and third['latest_updated'] and third['pruned'] == []
    assert third['pruned_incomplete'] == ([] if stays else [spoiled.name])
    assert os.path.lexists(spoiled) is stays, f'the directory where {why}'
    assert Path(first['dir']).is_dir() and (backups / 'latest').resolve() == Path(third['dir'])
    if why == 'it is a link, not a directory':
        assert spoiled.is_symlink() and _tree(tmp_path / 'elsewhere') == elsewhere, 'the link was followed'
    if why == 'it is a manual snapshot':
        assert (spoiled / 'mmr.duckdb').is_file() and (spoiled / MANIFEST).is_file()


def test_older_and_newest_are_by_name_never_by_when_a_directory_was_last_written(tmp_path):
    """A backdated run that completes: the failed night named AFTER it stays
    although its directory is the oldest on disk, and the one named BEFORE it
    goes although its directory was written last."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    named_later = Path(_failing(data, backups, 9, keep=5)['dir'])
    named_earlier = Path(_failing(data, backups, 1, keep=5)['dir'])
    os.utime(named_later, (946684800, 946684800))                   # written long ago
    future = dt.datetime.now().timestamp() + 86400
    os.utime(named_earlier, (future, future))                       # written "tomorrow"

    summary = _nightly(data, backups, 3, keep=5)

    assert summary['complete'] and summary['pruned_incomplete'] == [named_earlier.name]
    assert named_later.is_dir() and not named_earlier.exists()


def test_a_failing_run_never_removes_its_own_directory_and_keeps_the_newest_of_the_rest(tmp_path):
    """Its own directory is the OLDEST by name here (a backdated run): it is
    what the operator is about to read, and it is one of the `keep`."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    whole = _nightly(data, backups, 4, keep=2)
    for night in (5, 6, 7):
        _failing(data, backups, night, keep=5)
    # "Newest" is by name: the one named last was written longest ago, the one named first is being written.
    os.utime(backups / '2026-12-07T03-17-00_clean', (946684800, 946684800))
    future = dt.datetime.now().timestamp() + 86400
    os.utime(backups / '2026-12-05T03-17-00_clean', (future, future))

    own = _failing(data, backups, 1, keep=2)

    assert own['pruned_incomplete'] == ['2026-12-05T03-17-00_clean', '2026-12-06T03-17-00_clean']
    assert own['pruned'] == [] and own['latest_updated'] is False
    assert (Path(own['dir']) / MANIFEST).is_file() and (Path(own['dir']) / 'mmr.duckdb').is_file()
    assert _listing(backups) == ['2026-12-01T03-17-00_clean', '2026-12-04T03-17-00_clean',
                                 '2026-12-07T03-17-00_clean', 'latest']
    assert (backups / 'latest').resolve() == Path(whole['dir']) and _restorable(backups / 'latest', tmp_path / 'v')


def test_a_link_with_the_automatic_suffix_is_not_followed_not_counted_and_not_tried(tmp_path, caplog):
    """What a failed night left was moved to another disk and a link put in
    its place. The link is not one of the `keep`, nothing tries to remove it
    (not even to fail at it), and what it points at is not touched."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    moved = Path(_failing(data, backups, 1, keep=2)['dir'])
    _replaced_by_a_link(moved)
    elsewhere = _tree(tmp_path / 'elsewhere')
    assert moved.is_symlink() and elsewhere

    with caplog.at_level(logging.WARNING, logger='trader.data.db_backup'):
        failing = [_failing(data, backups, night, keep=2) for night in (2, 3)]
        complete = _nightly(data, backups, 4, keep=2)

    assert [run['pruned_incomplete'] for run in failing] == [[], []], 'the link took one of the two places'
    assert complete['pruned_incomplete'] == ['2026-12-02T03-17-00_clean', '2026-12-03T03-17-00_clean']
    assert moved.is_symlink() and _tree(tmp_path / 'elsewhere') == elsewhere
    assert [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING] == []


def test_with_keep_zero_and_for_a_named_backup_nothing_that_did_not_complete_is_removed(tmp_path, monkeypatch):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    _interrupted(monkeypatch, data, backups, 1)
    for night in (2, 3):
        assert _failing(data, backups, night, keep=0)['pruned_incomplete'] == []
    before = _listing(backups)

    complete = _nightly(data, backups, 4, keep=0)
    named = run_backup(data, backups, keep=1, name='milestone')
    a_failing_named_one = None
    (data / 'mmr_history.duckdb').write_bytes(b'unreadable tonight')
    try:
        a_failing_named_one = run_backup(data, backups, keep=1, name='torn_milestone')
    finally:
        (data / 'mmr_history.duckdb').unlink()

    assert complete['complete'] and named['complete'] and not a_failing_named_one['complete']
    assert [run['pruned_incomplete'] for run in (complete, named, a_failing_named_one)] == [[], [], []]
    assert _listing(backups) == sorted(before + [complete['timestamp'], 'latest', 'milestone', 'torn_milestone'])


def test_a_named_backup_that_failed_is_the_operators_also_under_a_name_with_the_automatic_suffix(tmp_path):
    """`--name 1999_milestone_clean` on a night one database could not be
    read: the manifest says manual and incomplete. Older by name than every
    automatic run, and never removed by one - complete or failing."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    (data / 'mmr_history.duckdb').write_bytes(b'unreadable tonight')
    named = run_backup(data, backups, keep=1, name='1999_milestone_clean')
    (data / 'mmr_history.duckdb').unlink()
    assert named['ok'] and not named['complete']
    assert json.loads((Path(named['dir']) / MANIFEST).read_text())['manual'] is True

    runs = [_failing(data, backups, 1, keep=1), _failing(data, backups, 2, keep=1), _nightly(data, backups, 3, keep=1)]

    assert [run['pruned_incomplete'] for run in runs] == [
        [], ['2026-12-01T03-17-00_clean'], ['2026-12-02T03-17-00_clean']]
    assert _listing(backups) == ['1999_milestone_clean', '2026-12-03T03-17-00_clean', 'latest']
    assert (Path(named['dir']) / 'mmr.duckdb').is_file()


def test_nothing_that_did_not_complete_is_removed_when_latest_could_not_be_moved(tmp_path, monkeypatch):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    failed = _failing(data, backups, 1, keep=3)
    _latest_cannot_be_moved(monkeypatch)

    summary = _nightly(data, backups, 2, keep=3)

    assert summary['complete'] and summary['latest_updated'] is False
    assert summary['pruned'] == [] and summary['pruned_incomplete'] == []
    assert Path(failed['dir']).is_dir()


def test_what_did_not_complete_is_removed_only_after_the_new_latest_is_on_disk(tmp_path, monkeypatch):
    """The order of events of a night that completes, with one failed night
    behind it: nothing is deleted before the link is renamed and synced."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    failed = Path(_failing(data, backups, 1, keep=3)['dir'])
    directory = os.stat(backups)
    events = []
    real_fsync, real_replace, real_rmtree = os.fsync, os.replace, shutil.rmtree

    def fsync(descriptor):
        synced = os.fstat(descriptor)
        if (synced.st_dev, synced.st_ino) == (directory.st_dev, directory.st_ino):
            events.append('the backups directory synced')
        return real_fsync(descriptor)

    def replace(source, destination, *args, **kwargs):
        if Path(destination).name == 'latest':
            events.append('latest moved')
        return real_replace(source, destination, *args, **kwargs)

    def rmtree(path, *args, **kwargs):
        if Path(path).parent == backups:
            events.append(f'{Path(path).name} deleted')
        return real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr(db_backup.os, 'fsync', fsync)
    monkeypatch.setattr(db_backup.os, 'replace', replace)
    monkeypatch.setattr(db_backup.shutil, 'rmtree', rmtree)

    summary = _nightly(data, backups, 2, keep=3)

    assert summary['pruned_incomplete'] == [failed.name] and (backups / 'latest').resolve() == Path(summary['dir'])
    assert events == ['latest moved', 'the backups directory synced', f'{failed.name} deleted'], events


def test_an_incomplete_snapshot_that_cannot_be_removed_is_a_warning_and_does_not_fail_the_backup(tmp_path,
                                                                                               monkeypatch, caplog):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    stuck, removable = (Path(_failing(data, backups, night, keep=5)['dir']) for night in (1, 2))
    real = db_backup.shutil.rmtree

    def rmtree(path, *args, **kwargs):
        if Path(path) == stuck:
            raise PermissionError('snapshot directory is read-only')
        return real(path, *args, **kwargs)

    monkeypatch.setattr(db_backup.shutil, 'rmtree', rmtree)
    with caplog.at_level(logging.WARNING, logger='trader.data.db_backup'):
        summary = _nightly(data, backups, 3, keep=5)

    assert summary['complete'] and summary['latest_updated'] and summary['pruned'] == []
    assert summary['pruned_incomplete'] == [removable.name], 'pruned_incomplete must list what was really removed'
    assert stuck.is_dir() and not removable.exists()
    warning, = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert warning == f'db-backup: removing incomplete snapshot {stuck} failed: snapshot directory is read-only'


def _left_without_a_manifest(backups: Path, name: str) -> Path:
    left = backups / name
    left.mkdir(parents=True)
    (left / 'mmr.duckdb').write_bytes(b'what had been copied')
    return left


@pytest.mark.parametrize('name, minutes, goes', [
    ('2026-12-09T03-12-05-250000_clean', 5, False),
    ('2026-12-09T02-18-05_clean', 59, False),
    ('2026-12-09T02-16-05_clean', 61, True),
    ('2026-12-09T01-17-05-250000_clean', 120, True),
    ('2026-12-09T03-47-05_clean', -30, False),             # named for an instant that has not come
])
def test_a_directory_with_no_manifest_is_another_run_still_copying_until_its_name_is_an_hour_old(
        tmp_path, monkeypatch, name, minutes, goes):
    """The nightly job is stopped after 60 minutes. A directory with no
    manifest that was started less than that long ago - by its NAME, which is
    the UTC instant its run started at - may be a run that is still copying;
    after that it is what an interrupted run left. Judged on the module's own
    clock, whose readings during this run are 03:17:05 to 03:17:30."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    (data / 'mmr_history.duckdb').write_bytes(b'unreadable tonight')
    left = _left_without_a_manifest(backups, name)
    os.utime(left, (946684800, 946684800))                  # when it was last written is not what is asked
    _ticking_clock(monkeypatch)

    summary = run_backup(data, backups, keep=1)             # a failing night: only its own directory is kept

    assert not summary['complete'] and Path(summary['dir']).is_dir()
    assert summary['pruned_incomplete'] == ([name] if goes else []), f'{minutes} minutes old'
    assert left.exists() is not goes


@pytest.mark.parametrize('written_ago, goes', [(5 * 60, False), (2 * 3600, True)])
def test_a_directory_with_no_manifest_whose_name_is_no_instant_is_judged_by_when_it_was_written(tmp_path,
                                                                                               written_ago, goes):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    left = _left_without_a_manifest(backups, '1999-before-the-move_clean')
    written = dt.datetime.now().timestamp() - written_ago
    os.utime(left, (written, written))

    summary = _nightly(data, backups, 1, keep=2)

    assert summary['complete'] and summary['pruned_incomplete'] == ([left.name] if goes else [])
    assert left.exists() is not goes


def test_a_manifest_that_cannot_be_read_is_no_evidence_the_directory_stays_and_a_warning_says_so(tmp_path, caplog):
    """`manifest.json` is there and reading it fails (here: it is a directory).
    That is not "no manifest" and not "a manifest that does not say complete"."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    unreadable = Path(_nightly(data, backups, 1, keep=5)['dir'])
    (unreadable / MANIFEST).unlink()
    (unreadable / MANIFEST).mkdir()
    with pytest.raises(OSError):
        (unreadable / MANIFEST).read_text()

    with caplog.at_level(logging.WARNING, logger='trader.data.db_backup'):
        summary = _nightly(data, backups, 2, keep=5)

    assert summary['complete'] and summary['latest_updated'] and summary['pruned_incomplete'] == []
    assert (unreadable / 'mmr.duckdb').is_file(), 'a directory whose manifest could not be read was deleted'
    warning, = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert warning.startswith(f'db-backup: the manifest of {unreadable} cannot be read (')
    assert warning.endswith('); the directory is left as it is')


def test_the_directory_latest_names_is_not_removed_whatever_has_become_of_it(tmp_path):
    """`latest` named a whole snapshot; a database in it was lost since. The
    nights that follow fail. What an operator opens first is still there."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    _journal(data / 'mmr.duckdb.execution.sqlite3')
    named = Path(_nightly(data, backups, 1, keep=1)['dir'])
    (named / 'mmr.duckdb').unlink()

    for night in (2, 3, 4):
        _failing(data, backups, night, keep=1)

    assert os.readlink(backups / 'latest') == named.name and (named / 'mmr.duckdb.execution.sqlite3').is_file()
    assert _listing(backups) == [named.name, '2026-12-04T03-17-00_clean', 'latest']


def _directory_removed_between_the_copies(monkeypatch):
    """The review's probe: the snapshot's directory is removed after the first
    copy (the journal's) and before the second - as another run that removes
    what looks abandoned would. The second copy re-creates the directory, and
    the manifest is written into what it re-created."""
    real = db_backup.backup_database

    def lose_the_directory_then_copy(source, destination, *args, **kwargs):
        shutil.rmtree(Path(destination).parent)
        return real(source, destination, *args, **kwargs)

    monkeypatch.setattr(db_backup, 'backup_database', lose_the_directory_then_copy)


@pytest.mark.parametrize('json_mode', [True, False])
def test_a_run_whose_directory_was_removed_under_it_between_two_copies_is_incomplete_and_ends_non_zero(
        install, monkeypatch, json_mode):
    """Every copy said ok and the manifest lists them all - in a directory that
    holds one of the two databases. It was reported complete: exit status 0
    and "DB backup -> <that directory>"."""
    _database(install.data / 'mmr.duckdb')
    _journal(install.data / 'mmr.duckdb.execution.sqlite3')
    assert install.backup(keep=3)[0] is None
    previous, = install.snapshots()
    _directory_removed_between_the_copies(monkeypatch)

    status, output = install.backup(json_mode=json_mode, keep=3)

    torn, = [name for name in install.snapshots() if name != previous]
    assert sorted(path.name for path in (install.backups / torn).iterdir()) == ['config', 'manifest.json', 'mmr.duckdb']
    assert status == 1, 'pycron records a snapshot that is missing a database as backed up'
    assert install.latest() == previous
    if json_mode:
        document = json.loads(output)['data']
        assert document['complete'] is False and document['latest_updated'] is False
        assert [item['ok'] for item in document['databases']] == [True, True]
    else:
        assert 'INCOMPLETE' in output and 'DB backup →' not in output


def test_a_run_whose_directory_was_removed_under_it_says_so_in_the_log_and_is_bounded_like_any_failed_night(
        tmp_path, monkeypatch, caplog):
    """Its manifest says complete. What the directory holds is what counts:
    the run reports incomplete, an ERROR says why, `latest` stays, and the
    next good night removes the directory."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    _journal(data / 'mmr.duckdb.execution.sqlite3')
    first = _nightly(data, backups, 1, keep=3)
    with monkeypatch.context() as patched:
        _directory_removed_between_the_copies(patched)
        with caplog.at_level(logging.ERROR, logger='trader.data.db_backup'):
            torn = _nightly(data, backups, 2, keep=3)

    assert (torn['ok'], torn['complete'], torn['latest_updated']) == (True, False, False)
    assert torn['pruned'] == [] and torn['pruned_incomplete'] == []
    assert json.loads(Path(torn['manifest']).read_text())['complete'] is True, 'the fixture: the manifest says whole'
    assert (backups / 'latest').resolve() == Path(first['dir'])
    error, = [record.getMessage() for record in caplog.records if record.levelno == logging.ERROR]
    assert error.startswith(f'db-backup: {torn["dir"]} does not hold what this run copied into it')

    third = _nightly(data, backups, 3, keep=3)

    assert third['complete'] and third['pruned_incomplete'] == [torn['timestamp']]
    assert not Path(torn['dir']).exists() and Path(first['dir']).is_dir()


@pytest.mark.parametrize('json_mode', [True, False])
def test_the_handler_says_what_it_removed_on_a_night_that_completes_and_on_one_that_does_not(install, monkeypatch,
                                                                                            json_mode):
    _database(install.data / 'mmr.duckdb')
    (install.data / 'mmr_history.duckdb').write_bytes(b'not a duckdb file at all' * 50)
    for _ in range(3):
        assert install.backup(json_mode=json_mode, keep=2)[0] == 1
    failed = install.snapshots()
    assert len(failed) == 2, 'three failing nights with --keep 2'

    status, output = install.backup(json_mode=json_mode, keep=2)

    assert status == 1 and len(install.snapshots()) == 2 and install.snapshots()[0] == failed[1]
    if json_mode:
        assert json.loads(output)['data']['pruned_incomplete'] == [failed[0]]
    else:
        assert _words('removed 1 older incomplete snapshot(s), keeping newest 2') in _words(output)
    left = install.snapshots()

    (install.data / 'mmr_history.duckdb').unlink()
    monkeypatch.setattr(cli, '_exit_code', 0)               # the failed nights before this one recorded theirs
    status, output = install.backup(json_mode=json_mode, keep=2)

    assert status is None and cli._exit_code == 0
    assert install.snapshots() == [install.latest()], 'the failed nights before a good one are gone'
    if json_mode:
        document = json.loads(output)['data']
        assert document['pruned_incomplete'] == left and document['pruned'] == []
    else:
        assert _words('removed 2 incomplete snapshot(s) older than this one') in _words(output)


# ── retention, for every sequence of nights ──────────────────────────────────

_night = st.tuples(st.sampled_from(['complete', 'complete', 'failing', 'interrupted', 'named']),
                   st.integers(min_value=0, max_value=3))


def _incomplete_automatic_snapshots(backups: Path, whole: list) -> list:
    """Read off the disk, not asked of the module: real directories with the
    automatic suffix that are not among the whole ones."""
    return sorted(path.name for path in backups.iterdir()
                  if path.is_dir() and not path.is_symlink() and path.name.endswith('_clean')
                  and path.name not in whole)


def _whole_automatic_snapshots(backups: Path) -> list:
    """Read off the disk, not asked of the module: directories whose own
    manifest says complete and not manual."""
    found = []
    for path in backups.iterdir() if backups.exists() else []:
        if path.is_dir() and not path.is_symlink() and (path / MANIFEST).exists():
            manifest = json.loads((path / MANIFEST).read_text())
            if manifest['complete'] is True and manifest['manual'] is False:
                found.append(path.name)
    return sorted(found)


@settings(max_examples=30, deadline=None, suppress_health_check=list(HealthCheck))
@given(st.lists(_night, min_size=1, max_size=7), st.permutations(list(range(1, 8))))
def test_for_every_sequence_of_nights_latest_is_the_newest_whole_snapshot_and_keep_is_how_many_stay(nights, days):
    """For ALL sequences of complete, failing and interrupted nights and named
    backups, taken in any order of timestamps with any --keep: a complete
    night adds one whole snapshot, points `latest` at the newest whole one and
    leaves the newest `keep` (0 = all); nothing else moves `latest` or removes
    a whole snapshot; a named backup is never removed; and `latest`, whenever
    it exists, can be restored.

    And what did NOT complete is bounded (decision 52 b; with keep 0 nothing is
    removed): a complete night removes every incomplete automatic snapshot
    older by name than its own and no other; a failing night leaves at most
    `keep` of them, its own and the newest by name of the rest; an interrupted
    night and a named backup remove nothing. `pruned_incomplete` is what went."""
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch)
        data, backups = root / 'data', root / 'backups'
        data.mkdir()
        _database(data / 'mmr.duckdb')
        whole, named, incomplete = [], [], []
        for index, ((kind, keep), day) in enumerate(zip(nights, days)):
            stamp = f'2026-12-{day:02d}T03-17-00'
            if kind == 'complete':
                summary = run_backup(data, backups, keep=keep, timestamp=stamp)
                whole = sorted(whole + [summary['timestamp']])
                pruned = whole[:-keep] if keep > 0 else []
                assert summary['complete'] and summary['latest_updated'] and summary['pruned'] == pruned
                whole = [name for name in whole if name not in pruned]
                older = [name for name in incomplete if name < summary['timestamp']] if keep > 0 else []
                assert summary['pruned_incomplete'] == older
                incomplete = [name for name in incomplete if name not in older]
            elif kind == 'failing':
                (data / 'mmr_history.duckdb').write_bytes(b'unreadable tonight')
                summary = run_backup(data, backups, keep=keep, timestamp=stamp)
                (data / 'mmr_history.duckdb').unlink()
                assert (summary['complete'], summary['latest_updated'], summary['pruned']) == (False, False, [])
                beyond = incomplete[:max(0, len(incomplete) - (keep - 1))] if keep > 0 else []
                assert summary['pruned_incomplete'] == beyond
                incomplete = sorted([name for name in incomplete if name not in beyond] + [summary['timestamp']])
                assert keep <= 0 or len(incomplete) <= keep
            elif kind == 'interrupted':
                real = db_backup.backup_database

                def copy_then_die(source, destination, *args, **kwargs):
                    real(source, destination, *args, **kwargs)
                    raise KeyboardInterrupt

                with mock.patch.object(db_backup, 'backup_database', copy_then_die):
                    with pytest.raises(KeyboardInterrupt):
                        run_backup(data, backups, keep=keep, timestamp=stamp)
                incomplete = sorted(incomplete + [f'{stamp}_clean'])
            else:
                summary = run_backup(data, backups, keep=keep, name=f'milestone-{index}')
                named.append(f'milestone-{index}')
                assert (summary['complete'], summary['latest_updated'], summary['pruned']) == (True, False, [])
                assert summary['pruned_incomplete'] == []

            assert _whole_automatic_snapshots(backups) == whole, f'after night {index} ({kind}, keep {keep})'
            assert _incomplete_automatic_snapshots(backups, whole) == incomplete, (
                f'after night {index} ({kind}, keep {keep})')
            assert all((backups / name / 'mmr.duckdb').is_file() for name in named), 'a named backup was removed'
            latest = backups / 'latest'
            if whole:
                assert latest.resolve().name == whole[-1], f'after night {index} ({kind}, keep {keep})'
            else:
                assert not latest.exists() and not latest.is_symlink()
        if whole:
            restore_snapshot(backups / 'latest', root / 'volume')
            assert _label(root / 'volume' / 'mmr.duckdb') == 'live'


# ── the two copies ───────────────────────────────────────────────────────────

class HeldSource:
    """`duckdb.connect` for `backup_database`: the attach of the source fails
    as a held file does, `collisions` times (None = always)."""

    def __init__(self, monkeypatch, collisions, error=None):
        self.attempts, self.waits = 0, []
        real_connect = duckdb.connect
        held = self

        class Connection:
            def __init__(self, connection):
                self._connection = connection

            def execute(self, sql, *args, **kwargs):
                if ' AS _src' in str(sql):
                    held.attempts += 1
                    if collisions is None or held.attempts <= collisions:
                        raise error or duckdb.IOException(
                            f'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held '
                            f'[attempt {held.attempts}]')
                return self._connection.execute(sql, *args, **kwargs)

            def __getattr__(self, name):
                return getattr(self._connection, name)

        me, real_sleep = threading.current_thread(), db_backup.time.sleep

        def connect(*args, **kwargs):
            connection = real_connect(*args, **kwargs)
            return Connection(connection) if threading.current_thread() is me else connection

        def sleep(seconds):
            return held.waits.append(seconds) if threading.current_thread() is me else real_sleep(seconds)

        monkeypatch.setattr(duckdb, 'connect', connect)
        monkeypatch.setattr(db_backup.time, 'sleep', sleep)


BACKUP_WAITS = [0.1, 0.2, 0.4, 0.8, 1.6, 2.0, 2.0, 2.0]


@pytest.mark.parametrize('collisions', [0, 1, 3, 7])
def test_a_backup_waits_for_a_writer_and_then_copies(tmp_path, monkeypatch, collisions):
    _database(tmp_path / 'mmr.duckdb')
    held = HeldSource(monkeypatch, collisions)
    monkeypatch.setattr(db_backup.random, 'random', lambda: 0.0)

    size = db_backup.backup_database(str(tmp_path / 'mmr.duckdb'), str(tmp_path / 'out' / 'nested' / 'copy.duckdb'))

    assert held.attempts == collisions + 1 and held.waits == BACKUP_WAITS[:collisions]
    assert size == (tmp_path / 'out' / 'nested' / 'copy.duckdb').stat().st_size > 0
    assert _label(tmp_path / 'out' / 'nested' / 'copy.duckdb') == 'live'


def test_a_backup_gives_up_on_a_source_that_stays_held_after_eight_attempts_and_leaves_no_copy(tmp_path,
                                                                                            monkeypatch):
    _database(tmp_path / 'mmr.duckdb')
    held = HeldSource(monkeypatch, None)
    monkeypatch.setattr(db_backup.random, 'random', lambda: 1.0)

    with pytest.raises(duckdb.IOException, match=r'Could not set lock.*\[attempt 8\]'):
        db_backup.backup_database(str(tmp_path / 'mmr.duckdb'), str(tmp_path / 'copy.duckdb'))

    assert held.attempts == 8
    assert held.waits == pytest.approx([wait + 0.1 for wait in BACKUP_WAITS]), 'each wait carries up to 0.1 s more'
    assert not (tmp_path / 'copy.duckdb').exists()


def test_the_number_of_attempts_is_the_callers(tmp_path, monkeypatch):
    _database(tmp_path / 'mmr.duckdb')
    held = HeldSource(monkeypatch, None)

    with pytest.raises(duckdb.IOException, match=r'\[attempt 2\]'):
        db_backup.backup_database(str(tmp_path / 'mmr.duckdb'), str(tmp_path / 'copy.duckdb'), max_attempts=2)

    assert held.attempts == 2 and len(held.waits) == 2


@pytest.mark.parametrize('error', [
    duckdb.IOException('IO Error: The file "mmr.duckdb" exists, but it is not a valid DuckDB database file!'),
    duckdb.CatalogException('Catalog Error: something else entirely'),
])
def test_a_backup_does_not_wait_for_a_failure_that_waiting_cannot_cure(tmp_path, monkeypatch, error):
    _database(tmp_path / 'mmr.duckdb')
    held = HeldSource(monkeypatch, None, error=error)

    with pytest.raises(type(error)) as raised:
        db_backup.backup_database(str(tmp_path / 'mmr.duckdb'), str(tmp_path / 'copy.duckdb'))

    assert raised.value is error and held.attempts == 1 and held.waits == []


def test_a_copy_left_by_an_earlier_attempt_is_replaced_not_appended_to(tmp_path):
    _database(tmp_path / 'mmr.duckdb', 'tonight')
    _database(tmp_path / 'copy.duckdb', 'left by an attempt that died')

    db_backup.backup_database(str(tmp_path / 'mmr.duckdb'), str(tmp_path / 'copy.duckdb'))

    assert _label(tmp_path / 'copy.duckdb') == 'tonight'


def test_a_backup_told_to_try_zero_times_fails_and_leaves_no_copy_not_even_an_old_one(tmp_path):
    """Nothing was copied tonight, so nothing at the destination may look as
    if it had been - and the caller gets an error, not a size."""
    _database(tmp_path / 'mmr.duckdb', 'tonight')
    _database(tmp_path / 'copy.duckdb', 'left by an attempt that died')

    with pytest.raises(RuntimeError) as failure:
        db_backup.backup_database(str(tmp_path / 'mmr.duckdb'), str(tmp_path / 'copy.duckdb'), max_attempts=0)

    assert str(failure.value) == 'backup failed' and not (tmp_path / 'copy.duckdb').exists()


def test_a_database_that_is_not_there_is_an_error_naming_it_and_creates_nothing(tmp_path):
    missing = tmp_path / 'data' / 'mmr.duckdb'

    with pytest.raises(FileNotFoundError) as failure:
        db_backup.backup_database(str(missing), str(tmp_path / 'backups' / 'mmr.duckdb'))

    assert str(failure.value) == f'source DB not found: {missing}'
    assert list(tmp_path.iterdir()) == [], 'asking for a backup created a directory'


def test_a_database_under_a_path_with_a_quote_in_it_is_backed_up_and_restored(tmp_path):
    """The path goes into an ATTACH statement as a literal."""
    data = tmp_path / "o'brien's data"
    data.mkdir()
    _database(data / 'mmr.duckdb', 'quoted')

    summary = run_backup(data, tmp_path / "o'brien's backups", name='recovery')

    assert summary['complete'], summary
    restore_snapshot(summary['dir'], tmp_path / "o'brien's volume")
    assert _label(tmp_path / "o'brien's volume" / 'mmr.duckdb') == 'quoted'


def test_a_journal_that_is_not_there_is_an_error_and_creates_nothing(tmp_path):
    with pytest.raises(FileNotFoundError):
        backup_sqlite_database(str(tmp_path / 'absent.sqlite3'), str(tmp_path / 'out' / 'copy.sqlite3'))
    assert not (tmp_path / 'absent.sqlite3').exists(), 'asking for a backup created the source'
    assert not (tmp_path / 'out').exists() or list((tmp_path / 'out').iterdir()) == []


def test_a_journal_copy_goes_into_a_directory_that_does_not_exist_yet(tmp_path):
    source = tmp_path / 'mmr.duckdb.execution.sqlite3'
    _journal(source)

    size = backup_sqlite_database(str(source), str(tmp_path / 'a' / 'b' / 'copy.sqlite3'))

    copy = tmp_path / 'a' / 'b' / 'copy.sqlite3'
    assert size == copy.stat().st_size > 0
    assert sorted(path.name for path in copy.parent.iterdir()) == ['copy.sqlite3'], 'staging was left behind'
    with sqlite3.connect(copy) as copied:
        assert copied.execute('SELECT count(*) FROM intents').fetchone() == (2000,)
        assert copied.execute('PRAGMA journal_mode').fetchone() == ('delete',), 'a snapshot must stand alone'
    copied.close()


def test_a_journal_copy_is_staged_inside_the_directory_it_ends_up_in(tmp_path, monkeypatch):
    """The final step is a rename, which is atomic - and possible at all -
    only within one filesystem. backups/ is a host mount; the system's
    temporary directory is not on it."""
    source = tmp_path / 'data' / 'mmr.duckdb.execution.sqlite3'
    source.parent.mkdir()
    _journal(source)
    destination = tmp_path / 'backups' / 'snapshot' / source.name
    renamed, real = [], db_backup.os.replace
    monkeypatch.setattr(db_backup.os, 'replace', lambda old, new: renamed.append((Path(old), Path(new))) or real(old, new))

    backup_sqlite_database(str(source), str(destination))

    (staged, published), = renamed
    assert published == destination and staged.name == destination.name
    assert staged.parent.parent == destination.parent, f'staged in {staged.parent}, published in {destination.parent}'
    assert list(destination.parent.iterdir()) == [destination]


def test_a_backup_does_not_write_to_the_journal_it_copies(tmp_path):
    """The journal as an unclean stop leaves it: commits still in the -wal and
    nobody connected. Opened read-write, the copy's own connection would fold
    that log into the file and delete it on close - the backup would have
    changed the evidence it was asked to preserve."""
    live = tmp_path / 'live'
    live.mkdir()
    writer = sqlite3.connect(live / 'mmr.duckdb.execution.sqlite3')
    writer.execute('PRAGMA journal_mode=WAL')
    writer.execute('PRAGMA wal_autocheckpoint=0')
    writer.execute('CREATE TABLE intents (id TEXT)')
    writer.executemany('INSERT INTO intents VALUES (?)', [(f'intent-{i}',) for i in range(50)])
    writer.commit()
    crashed = tmp_path / 'crashed'
    crashed.mkdir()
    for suffix in ('', '-wal', '-shm'):
        shutil.copyfile(str(live / 'mmr.duckdb.execution.sqlite3') + suffix,
                        str(crashed / 'mmr.duckdb.execution.sqlite3') + suffix)
    writer.close()
    journal, log = crashed / 'mmr.duckdb.execution.sqlite3', crashed / 'mmr.duckdb.execution.sqlite3-wal'
    before = (journal.read_bytes(), log.read_bytes())

    backup_sqlite_database(str(journal), str(tmp_path / 'copy.sqlite3'))

    assert log.exists(), 'the backup folded the journal\'s log into it and deleted the log'
    assert (journal.read_bytes(), log.read_bytes()) == before, 'the backup changed the journal it was copying'
    with sqlite3.connect(tmp_path / 'copy.sqlite3') as copy:
        assert copy.execute('SELECT count(*) FROM intents').fetchone() == (50,), 'commits in the log were not copied'
    copy.close()


@pytest.mark.parametrize('elapsed, finishes', [(29.9, True), (30.0, False), (45.0, False)])
def test_a_journal_copy_that_takes_longer_than_its_limit_is_abandoned(tmp_path, monkeypatch, elapsed, finishes):
    """A writer that never pauses must not hold the nightly job for ever: 30 s
    by default, and nothing published when it is exceeded."""
    source = tmp_path / 'mmr.duckdb.execution.sqlite3'
    _journal(source)
    clock, real, me = iter([1000.0]), db_backup.time.monotonic, threading.current_thread()
    monkeypatch.setattr(db_backup.time, 'monotonic',
                        lambda: next(clock, 1000.0 + elapsed) if threading.current_thread() is me else real())

    if finishes:
        assert backup_sqlite_database(str(source), str(tmp_path / 'copy.sqlite3')) > 0
        return
    with pytest.raises(TimeoutError, match='did not finish within 30s'):
        backup_sqlite_database(str(source), str(tmp_path / 'copy.sqlite3'))
    assert sorted(path.name for path in tmp_path.iterdir()) == [source.name]


def test_the_limit_is_looked_at_while_a_large_journal_is_being_copied_not_only_once_it_is_done(tmp_path,
                                                                                            monkeypatch):
    """Copied in one piece, a journal is read from start to end before anyone
    asks how long it has taken - the limit would bound nothing. The clock is
    counted, not read: once to set the limit, then once per batch of pages."""
    source = tmp_path / 'mmr.duckdb.execution.sqlite3'
    con = sqlite3.connect(source)
    con.execute('CREATE TABLE intents (id TEXT PRIMARY KEY, payload TEXT)')
    con.executemany('INSERT INTO intents VALUES (?, ?)', [(f'intent-{i:05d}', 'x' * 900) for i in range(4000)])
    con.commit()
    pages = con.execute('PRAGMA page_count').fetchone()[0]
    con.close()
    assert pages > 3 * 256, 'the fixture must be several batches long'
    asked, real, me = [], db_backup.time.monotonic, threading.current_thread()
    monkeypatch.setattr(db_backup.time, 'monotonic',
                        lambda: (asked.append(1), 1000.0)[1] if threading.current_thread() is me else real())

    backup_sqlite_database(str(source), str(tmp_path / 'copy.sqlite3'))

    assert len(asked) >= 1 + 3, f'{pages} pages copied and the limit was looked at {len(asked) - 1} time(s)'
    with sqlite3.connect(tmp_path / 'copy.sqlite3') as copy:
        assert copy.execute('SELECT count(*) FROM intents').fetchone() == (4000,)
    copy.close()


# ── the same module as the offline tool docker.sh runs ───────────────────────

def _offline(*arguments):
    """As `_snapshot_tool` runs it: the FILE, as a script, not the package."""
    process = subprocess.run([sys.executable, db_backup.__file__, *map(str, arguments)],
                             capture_output=True, text=True)
    try:
        document = json.loads(process.stdout)
    except ValueError:
        document = None
    return process.returncode, document, process.stderr


def test_the_offline_tool_exits_zero_only_for_a_complete_snapshot(tmp_path):
    good, bad, empty = tmp_path / 'good', tmp_path / 'bad', tmp_path / 'empty'
    for directory in (good, bad, empty):
        directory.mkdir()
    _database(good / 'mmr.duckdb')
    _database(bad / 'mmr.duckdb')
    (bad / 'mmr.duckdb.execution.sqlite3').write_bytes(b'not a sqlite database')

    status, document, _ = _offline('backup', good, tmp_path / 'backups-good', '--keep', '30')
    assert status == 0 and document['complete'] is True and document['kept'] == 30

    status, document, _ = _offline('backup', bad, tmp_path / 'backups-bad')
    assert status == 1 and document['complete'] is False and document['ok'] is True
    assert not (tmp_path / 'backups-bad' / 'latest').exists()

    status, document, _ = _offline('backup', empty, tmp_path / 'backups-empty')
    assert status == 1 and document['complete'] is False and document['databases'] == []

    status, document, _ = _offline('backup', good, tmp_path / 'backups-good', '--name', 'before_upgrade')
    assert status == 0 and document['timestamp'] == 'before_upgrade'
    assert (tmp_path / 'backups-good' / 'latest').resolve().name.endswith('_clean')


def _offline_on_a_night_latest_cannot_be_moved(*arguments):
    """The same FILE run as a script, in a process whose `os.replace` refuses
    to put anything in place of a `latest` entry."""
    program = (
        'import os, runpy, sys\n'
        'real = os.replace\n'
        'def replace(source, destination, *args, **kwargs):\n'
        '    if os.path.basename(str(destination)) == "latest":\n'
        '        raise PermissionError("read-only directory entry")\n'
        '    return real(source, destination, *args, **kwargs)\n'
        'os.replace = replace\n'
        'sys.argv = sys.argv[1:]\n'
        'runpy.run_path(sys.argv[0], run_name="__main__")\n')
    process = subprocess.run([sys.executable, '-c', program, db_backup.__file__, *map(str, arguments)],
                             capture_output=True, text=True)
    return process.returncode, json.loads(process.stdout), process.stderr


def test_the_offline_tool_exits_non_zero_when_the_snapshot_did_not_become_the_recovery_point(tmp_path):
    """BUG-377, behind `./docker.sh -B` with the stack down: it exited 0 on
    `complete` alone. Standard output stays the one JSON document."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    status, first, _ = _offline('backup', data, backups, '--keep', '1')
    assert status == 0 and first['latest_updated'] is True

    status, document, stderr = _offline_on_a_night_latest_cannot_be_moved('backup', data, backups, '--keep', '1')

    assert status == 1, 'docker.sh would print "Backup complete"'
    assert document['complete'] is True and document['latest_updated'] is False and document['pruned'] == []
    assert (backups / 'latest').resolve().name == first['timestamp'] and Path(first['dir']).is_dir()
    assert f'{backups}/latest still points at {first["timestamp"]}' in stderr and document['dir'] in stderr
    assert 'Nothing was pruned' in stderr

    status, document, stderr = _offline_on_a_night_latest_cannot_be_moved(
        'backup', data, backups, '--name', 'before_upgrade')
    assert status == 0 and document['timestamp'] == 'before_upgrade', 'a named backup never moves `latest`'
    assert 'still points at' not in stderr


def test_the_offline_tool_restores_once_and_fails_loudly_the_second_time(tmp_path):
    data = tmp_path / 'data'
    data.mkdir()
    _database(data / 'mmr.duckdb', 'restored')
    status, document, _ = _offline('backup', data, tmp_path / 'backups')
    assert status == 0

    status, marker, _ = _offline('restore', tmp_path / 'backups' / 'latest', tmp_path / 'volume')
    assert status == 0 and marker['status'] == 'BROKER_RECONCILIATION_REQUIRED'
    assert _label(tmp_path / 'volume' / 'mmr.duckdb') == 'restored'

    status, marker, stderr = _offline('restore', tmp_path / 'backups' / 'latest', tmp_path / 'volume')
    assert status != 0 and marker is None and 'refuses to overwrite' in stderr

    status, _, stderr = _offline('prune', data)
    assert status == 2, 'an unknown subcommand must not look like a successful backup'


def test_the_offline_tool_needs_nothing_from_the_package_it_may_have_to_restore():
    """docker.sh mounts this ONE file into the image and runs it there, so
    that recovery works before a rebuilt image is deployed."""
    source = Path(db_backup.__file__).read_text()
    if '# mutmut generated' in source:
        pytest.skip('a mutmut-generated copy of the module: its imports are not the source file\'s')
    tree = ast.parse(source)
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split('.')[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.add((node.module or '').split('.')[0] if node.level == 0 else 'RELATIVE')
    assert 'trader' not in imported and 'RELATIVE' not in imported
    assert imported <= {'argparse', 'datetime', 'hashlib', 'json', 'logging', 'os', 'random', 're', 'shutil', 'sqlite3',
                        'tempfile', 'time', 'uuid', 'pathlib', 'typing', 'duckdb', 'yaml'}, imported
    # yaml only where a configuration file is copied: a restore, and the copy of
    # the databases, do not need it.
    assert not [node for node in tree.body if isinstance(node, ast.Import) and node.names[0].name == 'yaml']
