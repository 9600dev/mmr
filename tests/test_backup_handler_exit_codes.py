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

Pinned as strict expected failures, stating the correct behaviour:
  * BUG-108 - on a Docker host the data directory is a shadow of the container
    volume. The stores refuse to open a database there; the backup handler
    does not, so a host-side run snapshots the HOST database, moves `latest`
    to it and prunes a real recovery point.
  * BUG-109 - a snapshot that did not complete is never removed: every failing
    night leaves one more directory holding a full copy of every database
    that did copy.
"""
import argparse
import ast
import json
import logging
import sqlite3
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from trader import mmr_cli as cli
from trader.container import Container
from trader.data import db_backup
from trader.data.db_backup import MANIFEST, backup_sqlite_database, restore_snapshot, run_backup
from trader.data.duckdb_store import SHADOWED_DB_MARKER, DuckDBConnection, ShadowedDatabaseError

BUG_108 = ('BUG-108: a host-side `mmr data backup` has no shadow-directory guard: it snapshots the host database, '
           'moves `latest` to it and prunes a recovery point of the live container volume')
BUG_109 = ('BUG-109: incomplete snapshots are never pruned - every failing night leaves another directory holding '
           'a full copy of every database that did copy')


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
        logging.disable(logging.CRITICAL)        # as the CLI entry point does: stdout is the document only
        try:
            try:
                cli._handle_data_backup(argparse.Namespace(**arguments))
                status = None
            except SystemExit as ex:
                status = ex.code
        finally:
            logging.disable(logging.NOTSET)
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
        'manifest.json', 'mmr.duckdb', 'mmr.duckdb.execution.sqlite3', 'mmr_history.duckdb']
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


def test_keep_and_name_reach_the_backup(install):
    _database(install.data / 'mmr.duckdb')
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

    assert seen == {'keep': 7, 'name': None}
    parsed = cli.build_parser().parse_args(['data', 'backup'])
    assert (parsed.keep, parsed.name) == (7, None)


def test_today_an_unconfigured_database_path_is_a_message_and_exit_status_zero(install, monkeypatch):
    """PIN of today's behaviour (WP-25 finding), not a requirement: with no
    `duckdb_path` the nightly job backs up nothing and still exits 0."""
    monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(config=lambda: {})))

    status, output = install.backup()

    assert status is None and json.loads(output) == {
        'success': False, 'message': 'duckdb_path not configured — nothing to back up'}
    assert not install.backups.exists()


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


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_108)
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
    assert status == 1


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


def test_the_manifest_says_what_was_copied_when_and_that_reconciliation_is_required(tmp_path):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    _journal(data / 'mmr.duckdb.execution.sqlite3')

    summary = _nightly(data, backups, 1)

    manifest = json.loads(Path(summary['manifest']).read_text())
    assert manifest['version'] == 1 and manifest['snapshot_id'] == '2026-12-01T03-17-00_clean'
    assert manifest['complete'] is True and manifest['inventory_stable'] is True and manifest['manual'] is False
    assert manifest['broker_reconciliation_required'] is True and manifest['consistency'] == 'per_database'
    assert manifest['started_at'] <= manifest['completed_at']
    assert [(item['db'], item['engine'], item['ok']) for item in manifest['databases']] == [
        ('mmr.duckdb', 'duckdb', True), ('mmr.duckdb.execution.sqlite3', 'sqlite', True)]
    for item in manifest['databases']:
        copy = Path(summary['dir']) / item['db']
        assert item['bytes'] == copy.stat().st_size and item['sha256'] == db_backup._sha256(copy)
        assert item['started_at'] <= item['completed_at']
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


@pytest.mark.parametrize('name', ['.', '..', 'a/b', '../outside', ''])
def test_a_snapshot_name_that_is_not_one_directory_name_is_refused_or_ignored(tmp_path, name):
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    if name == '':
        assert run_backup(data, backups, name=name, timestamp='2026-12-01')['timestamp'] == '2026-12-01_clean'
        return
    with pytest.raises(ValueError, match='single directory name'):
        run_backup(data, backups, name=name)
    with pytest.raises(ValueError, match='single directory name'):
        run_backup(data, backups, timestamp=name)
    assert not (tmp_path / 'outside').exists() and not backups.exists()


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_109)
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
    tree = ast.parse(Path(db_backup.__file__).read_text())
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split('.')[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.add((node.module or '').split('.')[0] if node.level == 0 else 'RELATIVE')
    assert 'trader' not in imported and 'RELATIVE' not in imported
    assert imported <= {'argparse', 'datetime', 'hashlib', 'json', 'logging', 'os', 'random', 'shutil', 'sqlite3',
                        'tempfile', 'time', 'uuid', 'pathlib', 'typing', 'duckdb'}, imported
