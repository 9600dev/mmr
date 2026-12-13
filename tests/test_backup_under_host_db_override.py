"""`mmr data backup` with `MMR_ALLOW_HOST_DB=1` set beside the shadow marker: the owner's.

BUG-108 has two halves. The first is fixed: on a Docker host the backup
handler refuses the directory the stores refuse
(tests/test_backup_refuses_host_shadow.py). This file is the second.

`MMR_ALLOW_HOST_DB=1` is a documented, deliberate mode - "use a separate
host-side database" - and the stores honour it (one warning on stderr, then
the open is allowed; tests/test_duckdb_store.py::TestShadowedHostDatabase).
The backup handler now asks the stores' question, so it honours it too, and
under it does what it always did: a complete snapshot of the HOST database
into `backups/`, `latest` moved to it, the older automatic snapshots pruned
to `--keep`. That directory is where the container's own nightly snapshots
go, and `backups/latest` is what an empty container volume is seeded from.

Whether that may happen is not this fix's to decide (decision 23(e)): the
variable has a legitimate reading - a host-run stack on a machine that still
carries the marker can only run with it set, and its nightly job is this
command - and refusing there would change what the override permits. The
recommendation on file is a sibling `backups_host/` with its own `latest`.

So: today's behaviour is pinned BY NAME as today's (not as a requirement),
and the statement that would close the remaining exposure is a strict
expected failure.
"""
from __future__ import annotations

import json
import logging
import os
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
DECISION_23E = ('decision needed: 23(e) - with MMR_ALLOW_HOST_DB=1 beside the shadow marker `mmr data backup` still '
                'writes the HOST database into backups/, moves `latest` to it and prunes the container volume\'s '
                'recovery points (BUG-108, the part that is not a defect of the handler but a question about the '
                'override). Recommendation on file: a sibling backups_host/ with its own `latest`')
# The override, and the command kept on the host: what a host-run stack's nightly job has.
OVERRIDE = {'MMR_ALLOW_HOST_DB': '1', 'MMR_NO_CONTAINER_PROXY': None, 'MMR_CONTAINER': None}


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
    return SimpleNamespace(data=data, backups=backups)


def _backup(*flags):
    """The command as the nightly job runs it, with the override in the
    environment. Logging is off, as in a process the entry point started."""
    logging.disable(logging.CRITICAL)
    try:
        return run_mmr(['--json', 'data', 'backup', *flags], RecordingSdk(), environ=OVERRIDE)
    finally:
        logging.disable(logging.NOTSET)


def _volumes_recovery_points(host) -> list:
    return sorted(path.name for path in host.backups.iterdir()
                  if path.is_dir() and not path.is_symlink() and _label(path / 'mmr.duckdb') == LIVE)


def test_today_under_the_override_the_host_database_becomes_latest_and_the_volumes_snapshots_are_pruned(host):
    """PIN of today's behaviour, not a requirement (decision 23(e)). Exactly
    what the handler did before the fix, for every caller; it now takes the
    override to get it."""
    result = _backup('--keep', '2')

    document = json.loads(result.stdout)
    assert result.returncode == 0 and document['data']['complete'] is True
    assert document['data']['latest_updated'] is True
    assert document['data']['pruned'] == ['2026-12-05T03-17-00_clean', '2026-12-06T03-17-00_clean']
    assert os.readlink(host.backups / 'latest') == document['data']['timestamp']
    assert _label(host.backups / 'latest' / 'mmr.duckdb') == HOST, 'an empty volume would be seeded from this'
    assert _volumes_recovery_points(host) == ['2026-12-07T03-17-00_clean']


def test_today_under_the_override_a_named_backup_of_the_host_database_lands_beside_the_volumes(host):
    """PIN of today's behaviour. A named snapshot never moves `latest` and
    never prunes, so the volume's recovery points are all still there - with
    a directory of the host's among them that only its content tells apart."""
    result = _backup('--name', 'milestone')

    document = json.loads(result.stdout)
    assert result.returncode == 0 and document['data']['complete'] is True
    assert document['data']['latest_updated'] is False and document['data']['pruned'] == []
    assert _label(host.backups / 'milestone' / 'mmr.duckdb') == HOST
    assert _label(host.backups / 'latest' / 'mmr.duckdb') == LIVE
    assert len(_volumes_recovery_points(host)) == 3


def test_under_the_override_the_stores_warning_is_said_once_and_stdout_is_still_the_document(host):
    """What changed under the override with the fix, and all that changed:
    the handler asks the store, and the store says once, on stderr, that the
    host-side database is not the live one. stdout is the JSON document as
    before."""
    first, second = _backup('--name', 'one'), _backup('--name', 'two')

    assert json.loads(first.stdout)['data']['complete'] is True
    assert json.loads(second.stdout)['data']['complete'] is True
    warning = f'WARNING: MMR_ALLOW_HOST_DB=1 — using host-side {host.data / "mmr.duckdb"}, which is NOT the live'
    assert warning in first.stderr and 'WARNING' not in second.stderr


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=DECISION_23E)
def test_a_snapshot_of_a_shadowed_directory_never_becomes_what_an_empty_volume_is_seeded_from(host):
    """The statement that would close what is left of BUG-108: whatever the
    override allows the command to copy, `backups/latest` names a snapshot of
    the volume and none of the volume's recovery points is deleted for it."""
    _backup('--keep', '2')

    seeded_from = _label(host.backups / 'latest' / 'mmr.duckdb')
    assert seeded_from == LIVE, f'an empty volume would now be seeded from: {seeded_from}'
    assert len(_volumes_recovery_points(host)) == 3, 'a recovery point of the volume was pruned'
