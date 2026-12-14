"""`mmr data backup` with `MMR_ALLOW_HOST_DB=1` set beside the shadow marker: `backups_host/`.

BUG-108 has two halves. The first: on a Docker host the backup handler
refuses the directory the stores refuse
(tests/test_backup_refuses_host_shadow.py). This file is the second.

`MMR_ALLOW_HOST_DB=1` is a documented, deliberate mode - "use a separate
host-side database" - and the stores honour it (one warning on stderr, then
the open is allowed; tests/test_duckdb_store.py::TestShadowedHostDatabase).
The backup handler asks the stores' question, so it honours it too. Until
decision 52 (23(e)) it then did what it always did: a complete snapshot of
the HOST database into `backups/`, `latest` moved to it, the older automatic
snapshots pruned to `--keep` - in the directory where the container's own
nightly snapshots go, whose `latest` is what an empty container volume is
seeded from.

The owner's answer (2026-12-13): "host-override backup goes to
backups_host/" - a sibling directory with its own `latest` and its own
retention, so `backups/latest` only ever names a snapshot of the volume.

1. With the marker beside the databases and the override spelled exactly,
   the snapshot is written under `backups_host/`; `backups/` is not read,
   written, pruned or listed.
2. The output says so: the directory, and that `backups/latest` was not
   touched. The `--json` document carries `backup_dir` and
   `host_database: true`.
3. Without the marker nothing changes, whatever the variable says:
   `backups/`. With the marker and without the override the refusal stands.
"""
from __future__ import annotations

import json
import logging
import os
import shutil
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from agent_surface_harness import (RecordingSdk, no_role_from_the_shell,  # noqa: F401 (fixtures)
                                   nothing_leaves_the_process, run_mmr)
from trader.container import Container
from trader.data.db_backup import run_backup
from trader.data.duckdb_store import SHADOWED_DB_MARKER

LIVE = 'the live trading database (container volume)'
HOST = 'a host-side database (not the live book)'
# The override, and the command kept on the host: what a host-run stack's nightly job has.
OVERRIDE = {'MMR_ALLOW_HOST_DB': '1', 'MMR_NO_CONTAINER_PROXY': None, 'MMR_CONTAINER': None}
VOLUMES_THREE = [f'2026-12-0{day}T03-17-00_clean' for day in (5, 6, 7)]


def _database(path: Path, label: str):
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


@pytest.fixture
def host(tmp_path, monkeypatch):
    """A Docker host: the marker and a host-side database in `data/`, the
    container volume's three nightly recovery points in `backups/`."""
    data, backups, volume = tmp_path / 'data', tmp_path / 'backups', tmp_path / 'container-volume'
    data.mkdir()
    volume.mkdir()
    _database(volume / 'mmr.duckdb', LIVE)
    for day in (5, 6, 7):
        assert run_backup(volume, backups, keep=7, timestamp=f'2026-12-0{day}T03-17-00')['complete']
    (data / SHADOWED_DB_MARKER).write_text('written by docker.sh up()')
    _database(data / 'mmr.duckdb', HOST)
    config = {'duckdb_path': str(data / 'mmr.duckdb')}
    monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(config=lambda: config)))
    return SimpleNamespace(data=data, backups=backups, backups_host=tmp_path / 'backups_host',
                           marker=data / SHADOWED_DB_MARKER)


def _run(argv, variables):
    """The command with these variables in the environment. Logging is off,
    as in a process the entry point started."""
    logging.disable(logging.CRITICAL)
    try:
        return run_mmr(argv, RecordingSdk(), environ=variables)
    finally:
        logging.disable(logging.NOTSET)


def _backup(*flags):
    """The command as the nightly job runs it, with the override in the
    environment."""
    return _run(['--json', 'data', 'backup', *flags], OVERRIDE)


def _volumes_recovery_points(host) -> list:
    return sorted(path.name for path in host.backups.iterdir()
                  if path.is_dir() and not path.is_symlink() and _label(path / 'mmr.duckdb') == LIVE)


def _everything_under(top: Path) -> dict:
    """Every file's bytes and where every link points - to say that NOTHING
    changed in a directory."""
    found = {}
    for path in sorted(top.rglob('*')):
        key = str(path.relative_to(top))
        if path.is_symlink():
            found[key] = ('link', os.readlink(path))
        elif path.is_file():
            found[key] = ('file', path.read_bytes())
        else:
            found[key] = ('directory',)
    return found


def _snapshots(directory: Path) -> list:
    return sorted(path.name for path in directory.iterdir() if path.is_dir() and not path.is_symlink())


def _words(text: str) -> str:
    """Rich breaks a long line where it likes; the words are what is compared."""
    return ''.join(text.split())


# ── rule 1: the snapshot of the host database goes to backups_host/ ──────────

def test_under_the_override_the_host_database_goes_to_backups_host_and_the_volumes_snapshots_are_all_there(host):
    """The automatic snapshot. It was: the host database became
    `backups/latest` and two of the volume's three recovery points were
    pruned for it."""
    before = _everything_under(host.backups)

    result = _backup('--keep', '2')

    document = json.loads(result.stdout)
    assert result.returncode == 0 and document['data']['complete'] is True
    assert document['data']['latest_updated'] is True and document['data']['pruned'] == []
    assert document['data']['dir'] == str(host.backups_host / document['data']['timestamp'])
    assert os.readlink(host.backups_host / 'latest') == document['data']['timestamp']
    assert _label(host.backups_host / 'latest' / 'mmr.duckdb') == HOST
    assert _everything_under(host.backups) == before, 'backups/ is not byte for byte what it was'
    assert _label(host.backups / 'latest' / 'mmr.duckdb') == LIVE
    assert _volumes_recovery_points(host) == VOLUMES_THREE


def test_under_the_override_a_named_backup_of_the_host_database_lands_in_backups_host(host):
    """The named snapshot: it never moved `latest` and never pruned, but it
    used to land among the volume's recovery points, where only its content
    told it apart."""
    before = _everything_under(host.backups)

    result = _backup('--name', 'milestone')

    document = json.loads(result.stdout)
    assert result.returncode == 0 and document['data']['complete'] is True
    assert document['data']['latest_updated'] is False and document['data']['pruned'] == []
    assert _label(host.backups_host / 'milestone' / 'mmr.duckdb') == HOST
    assert _snapshots(host.backups_host) == ['milestone'] and not (host.backups_host / 'latest').exists()
    assert _everything_under(host.backups) == before, 'backups/ is not byte for byte what it was'
    assert _label(host.backups / 'latest' / 'mmr.duckdb') == LIVE
    assert _volumes_recovery_points(host) == VOLUMES_THREE


def test_under_the_override_the_stores_warning_is_said_once_and_stdout_is_still_the_document(host):
    """The handler asks the store, and the store says once, on stderr, that
    the host-side database is not the live one. stdout is the JSON document
    as before."""
    first, second = _backup('--name', 'one'), _backup('--name', 'two')

    assert json.loads(first.stdout)['data']['complete'] is True
    assert json.loads(second.stdout)['data']['complete'] is True
    warning = f'WARNING: MMR_ALLOW_HOST_DB=1 — using host-side {host.data / "mmr.duckdb"}, which is NOT the live'
    assert warning in first.stderr and 'WARNING' not in second.stderr


def test_a_snapshot_of_a_shadowed_directory_never_becomes_what_an_empty_volume_is_seeded_from(host):
    """The statement that would close what is left of BUG-108: whatever the
    override allows the command to copy, `backups/latest` names a snapshot of
    the volume and none of the volume's recovery points is deleted for it."""
    _backup('--keep', '2')

    seeded_from = _label(host.backups / 'latest' / 'mmr.duckdb')
    assert seeded_from == LIVE, f'an empty volume would now be seeded from: {seeded_from}'
    assert len(_volumes_recovery_points(host)) == 3, 'a recovery point of the volume was pruned'


def test_retention_is_applied_inside_backups_host_and_nowhere_else(host):
    before = _everything_under(host.backups)

    runs = [json.loads(_backup('--keep', '2').stdout)['data'] for _ in range(4)]

    assert [run['pruned'] for run in runs] == [[], [], [runs[0]['timestamp']], [runs[1]['timestamp']]]
    assert _snapshots(host.backups_host) == [runs[2]['timestamp'], runs[3]['timestamp']]
    assert os.readlink(host.backups_host / 'latest') == runs[3]['timestamp']
    assert _everything_under(host.backups) == before, 'retention reached into backups/'
    assert _volumes_recovery_points(host) == VOLUMES_THREE


def test_backups_is_not_even_created_for_a_snapshot_of_the_host_database(host):
    """Not read, written, pruned or listed: a host whose `backups/` does not
    exist still has none afterwards."""
    shutil.rmtree(host.backups)

    document = json.loads(_backup().stdout)

    assert document['data']['complete'] is True and not host.backups.exists()
    assert _label(host.backups_host / 'latest' / 'mmr.duckdb') == HOST


# ── rule 2: the output says where the snapshot went ──────────────────────────

KINDS = {'automatic': ('--keep', '2'), 'named': ('--name', 'milestone')}


@pytest.mark.parametrize('kind', sorted(KINDS))
def test_the_json_document_names_the_directory_and_says_the_database_is_the_hosts(host, kind):
    document = json.loads(_backup(*KINDS[kind]).stdout)

    assert document['title'] == 'DB Backup'
    assert document['data']['backup_dir'] == str(host.backups_host)
    assert document['data']['host_database'] is True
    assert Path(document['data']['dir']).parent == host.backups_host


@pytest.mark.parametrize('kind', sorted(KINDS))
def test_the_text_says_the_directory_and_that_what_an_empty_volume_is_seeded_from_was_not_touched(host, kind):
    result = _run(['data', 'backup', *KINDS[kind]], OVERRIDE)

    said = _words(result.stdout)
    assert result.returncode == 0
    assert _words(f'host-side database (MMR_ALLOW_HOST_DB=1 beside the shadow marker): its snapshots go to '
                  f'{host.backups_host}. {host.backups}/latest - what an empty container volume is seeded from - '
                  f'was not touched.') in said
    assert _words(f'DB backup → {host.backups_host}/') in said
    assert _words(f'latest → {host.backups_host}/latest') in said
    assert _words(f'latest → {host.backups}/latest') not in said


def test_an_incomplete_snapshot_of_the_host_database_is_said_to_be_in_backups_host_too(host):
    """The branch that exits 1: a database that cannot be copied. The
    directory is still named, in both forms, and `backups/` is as it was."""
    (host.data / 'broken.duckdb').write_bytes(b'not a database')
    before = _everything_under(host.backups)

    as_json, as_text = _backup(), _run(['data', 'backup'], OVERRIDE)

    document = json.loads(as_json.stdout)
    assert as_json.returncode == 1 and document['data']['complete'] is False
    assert document['data']['backup_dir'] == str(host.backups_host) and document['data']['host_database'] is True
    assert as_text.returncode == 1 and 'INCOMPLETE' in as_text.stdout
    assert _words(f'its snapshots go to {host.backups_host}.') in _words(as_text.stdout)
    assert not (host.backups_host / 'latest').exists()
    assert _everything_under(host.backups) == before


# ── rule 3: the MARKER decides, with the override spelled exactly ────────────

SPELLINGS = {'exactly 1': '1', 'unset': None, '0': '0', 'true': 'true', 'padded': ' 1', 'empty': ''}


@pytest.mark.parametrize('output', ['json', 'text'])
@pytest.mark.parametrize('kind', sorted(KINDS))
@pytest.mark.parametrize('spelling', sorted(SPELLINGS))
@pytest.mark.parametrize('marker', [True, False], ids=['marker', 'no marker'])
def test_which_directory_is_written_for_every_marker_override_kind_and_output(host, marker, spelling, kind, output):
    """{marker, no marker} x {override exactly '1', other spellings, unset} x
    {automatic, --name} x {--json, text}. With the marker `backups/` is
    unchanged in every cell; without it `backups_host/` never appears - also
    with the variable set (a non-Docker host that has it set has ONE
    database, and its backups stay where they were)."""
    if not marker:
        host.marker.unlink()
    before = _everything_under(host.backups)
    argv = (['--json'] if output == 'json' else []) + ['data', 'backup', *KINDS[kind]]

    result = _run(argv, {**OVERRIDE, 'MMR_ALLOW_HOST_DB': SPELLINGS[spelling]})

    document = json.loads(result.stdout) if output == 'json' else None
    if marker and spelling == 'exactly 1':
        assert result.returncode == 0
        assert _everything_under(host.backups) == before
        (written,) = _snapshots(host.backups_host)
        assert _label(host.backups_host / written / 'mmr.duckdb') == HOST
        assert (host.backups_host / 'latest').is_symlink() is (kind == 'automatic')
        if document:
            assert document['data']['backup_dir'] == str(host.backups_host)
            assert document['data']['host_database'] is True
    elif marker:
        assert result.returncode == 1, 'the refusal stands'
        assert _everything_under(host.backups) == before
        assert not host.backups_host.exists()
        if document:
            assert document['success'] is False and 'backups_host' not in document['message']
        else:
            assert 'backups_host' not in result.stdout
    else:
        assert result.returncode == 0
        assert not host.backups_host.exists(), 'a host with no marker had its backups moved'
        (written,) = set(_snapshots(host.backups)) - set(VOLUMES_THREE)
        assert _label(host.backups / written / 'mmr.duckdb') == HOST
        if kind == 'automatic':
            assert os.readlink(host.backups / 'latest') == written
            assert _snapshots(host.backups) == [VOLUMES_THREE[2], written]
        else:
            assert os.readlink(host.backups / 'latest') == VOLUMES_THREE[2]
            assert _snapshots(host.backups) == sorted([*VOLUMES_THREE, written])
        if document:
            assert 'backup_dir' not in document['data'] and 'host_database' not in document['data']
            assert Path(document['data']['dir']).parent == host.backups
        else:
            assert 'host-side database' not in result.stdout
            assert _words(f'latest → {host.backups}/latest') in _words(result.stdout)
