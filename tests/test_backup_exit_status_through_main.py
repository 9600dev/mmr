"""`mmr data backup`: the exit status of the PROCESS, through the real `main()`.

Whether last night's recovery point exists is known to the operator from one
thing: the exit status pycron records for `mmr data backup --keep 7`
(`pycron_status.json`, `scripts/monitor_health.sh`). The handler's own tests
(tests/test_backup_handler_exit_codes.py) call the handler; two of its
failures are *recorded* for `main()` to end with instead of raised, so that
the same command typed in the REPL does not end the operator's session. This
file runs the command line itself and reads the status the process ends with.

  * BUG-377 - the snapshot is complete and `latest` could not be moved to it:
    the link still names the previous snapshot, nothing is pruned, and an
    empty database volume would be seeded from the older one. The process
    ended 0 and printed "latest → <backups>/latest".
  * BUG-378 - no database path configured: the job, which runs in text mode,
    printed that there is nothing to back up and the process ended 0.
"""
from __future__ import annotations

import json
import logging
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from agent_surface_harness import (RecordingSdk, no_role_from_the_shell,  # noqa: F401 (fixtures)
                                   nothing_leaves_the_process, run_mmr)
from trader.container import Container
from trader.data import db_backup
from trader.data.db_backup import run_backup

LAST_NIGHT = '2026-12-07T03-17-00_clean'


def _database(path: Path):
    con = duckdb.connect(str(path))
    con.execute('CREATE TABLE origin (label VARCHAR)')
    con.close()


def _words(text: str) -> str:
    """Rich breaks a long line where it likes; the words are what is compared."""
    return ''.join(text.split())


def _snapshots(directory: Path) -> list:
    return sorted(path.name for path in directory.iterdir() if path.is_dir() and not path.is_symlink())


@pytest.fixture
def install(tmp_path, monkeypatch):
    """An install that is not a Docker host: `data/` with the trading
    database, `backups/` with last night's recovery point and `latest` on it."""
    data, backups = tmp_path / 'data', tmp_path / 'backups'
    data.mkdir()
    _database(data / 'mmr.duckdb')
    assert run_backup(data, backups, keep=7, timestamp=LAST_NIGHT.removesuffix('_clean'))['latest_updated']
    config = {'duckdb_path': str(data / 'mmr.duckdb')}
    monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(config=lambda: config)))
    return SimpleNamespace(data=data, backups=backups, config=config)


@pytest.fixture
def latest_cannot_be_moved(monkeypatch):
    real = db_backup.os.replace

    def replace(source, destination, *args, **kwargs):
        if Path(destination).name == 'latest':
            raise PermissionError('read-only directory entry')
        return real(source, destination, *args, **kwargs)

    monkeypatch.setattr(db_backup.os, 'replace', replace)


def _run(argv):
    """As a process the entry point started: logging off."""
    logging.disable(logging.CRITICAL)
    try:
        return run_mmr(argv, RecordingSdk())
    finally:
        logging.disable(logging.NOTSET)


# ── BUG-377 ──────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('output', ['json', 'text'])
def test_the_nightly_job_ends_non_zero_when_latest_was_not_moved_to_its_snapshot(install, latest_cannot_be_moved,
                                                                                output):
    """The job as pycron runs it (`--keep`), on a night the link cannot be
    replaced."""
    result = _run((['--json'] if output == 'json' else []) + ['data', 'backup', '--keep', '1'])

    assert result.returncode == 1, 'the scheduler records the night as backed up'
    written, = set(_snapshots(install.backups)) - {LAST_NIGHT}
    assert (install.backups / 'latest').resolve().name == LAST_NIGHT
    assert (install.backups / LAST_NIGHT / 'mmr.duckdb').is_file(), 'the snapshot `latest` names was pruned'
    if output == 'json':
        document = json.loads(result.stdout)
        assert document['title'] == 'DB Backup' and document['data']['complete'] is True
        assert document['data']['latest_updated'] is False and document['data']['pruned'] == []
        assert Path(document['data']['dir']).name == written
    else:
        said = _words(result.stdout)
        assert 'latest→' not in said
        assert _words(f'{install.backups}/latest still points at {LAST_NIGHT}') in said
        assert written in said and _words('Nothing was pruned') in said


@pytest.mark.parametrize('output', ['json', 'text'])
@pytest.mark.parametrize('flags, moved', [(('--keep', '1'), True), (('--name', 'before_upgrade'), False)],
                         ids=['automatic', 'named'])
def test_a_night_whose_snapshot_is_the_recovery_point_and_a_named_backup_end_zero(install, flags, moved, output):
    """Controls: the healthy job, and a named backup - which never moves
    `latest` and is no failure for that."""
    result = _run((['--json'] if output == 'json' else []) + ['data', 'backup', *flags])

    assert result.returncode == 0
    assert ((install.backups / 'latest').resolve().name != LAST_NIGHT) is moved
    if output == 'json':
        assert json.loads(result.stdout)['data']['latest_updated'] is moved
    else:
        assert 'stillpointsat' not in _words(result.stdout)
        if moved:
            assert _words(f'latest → {install.backups}/latest') in _words(result.stdout)


@pytest.mark.parametrize('flags', [('--keep', '1'), ('--name', 'before_upgrade')], ids=['automatic', 'named'])
def test_what_is_copied_linked_and_pruned_on_a_healthy_night_is_what_it_was(install, flags):
    """Must not change: the copy, the link and the retention."""
    result = _run(['--json', 'data', 'backup', *flags])

    data = json.loads(result.stdout)['data']
    written, = set(_snapshots(install.backups)) - {LAST_NIGHT} or {None}
    if flags[0] == '--keep':
        assert data['pruned'] == [LAST_NIGHT] and _snapshots(install.backups) == [data['timestamp']]
        assert (install.backups / 'latest').resolve().name == data['timestamp']
    else:
        assert written == 'before_upgrade' and data['pruned'] == []
        assert (install.backups / 'latest').resolve().name == LAST_NIGHT
    assert sorted(path.name for path in Path(data['dir']).iterdir()) == ['config', 'manifest.json', 'mmr.duckdb']


# ── BUG-378 ──────────────────────────────────────────────────────────────────

def _everything_under(top: Path) -> list:
    return sorted(str(path.relative_to(top)) for path in top.rglob('*'))


@pytest.mark.parametrize('output', ['json', 'text'])
@pytest.mark.parametrize('flags', [('--keep', '7'), ('--name', 'before_upgrade')], ids=['automatic', 'named'])
def test_the_job_ends_non_zero_when_no_database_path_is_configured_and_creates_nothing(install, flags, output):
    """A trader.yaml that has lost its `duckdb_path` line. In text mode - how
    pycron runs the job - the process ended 0; with --json it ended 1 before
    the repair too (control)."""
    install.config.clear()
    before = _everything_under(install.backups.parent)

    result = _run((['--json'] if output == 'json' else []) + ['data', 'backup', *flags])

    assert result.returncode == 1, 'the scheduler records a night with no backup as backed up'
    assert _everything_under(install.backups.parent) == before, 'something was created or removed'
    if output == 'json':
        assert json.loads(result.stdout) == {
            'success': False, 'message': 'duckdb_path not configured — nothing to back up'}
    else:
        assert _words(result.stdout) == _words('duckdb_path not configured — nothing to back up')
