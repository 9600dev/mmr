"""`mmr data backup` refuses the host-side shadow of the container volume (BUG-108).

On a Docker install `~/.local/share/mmr/data` exists twice: inside the
container it IS the database volume; on the host it is a directory the volume
covers, which `docker.sh up()` marks with `.db_in_container_volume`. Every
store refuses to open a database beside that marker. The backup did not: its
copy attaches the files with a connection of its own, never through a store.
With any `*.duckdb` in the host directory it wrote a complete snapshot of the
HOST database into `backups/` - the directory the container's own snapshots
go to - moved `latest` to it, and pruned the volume's recovery points down to
`--keep`. `backups/latest` is what an empty volume is seeded from.

The container proxy keeps `mmr data backup` away from the host
handler only while docker answers and the container is running. Every other
way reaches it, and each is a row of the table below:

  * typed in the host REPL when the container is unavailable;
  * one-shot with `MMR_NO_CONTAINER_PROXY=1`;
  * one-shot with no docker / podman on PATH;
  * one-shot with the container not running.

Since the fix the handler asks the stores' own question
(`duckdb_store._assert_not_shadowed`) before it copies anything and refuses:
exit status 1, `success: false`, nothing created under `backups/`, `latest`
and every snapshot as they were - and, in the REPL, the session goes on. The
last section is the reason that matters most: the commands that reduce a
position are untouched by any of it.

What the command does when the operator has set `MMR_ALLOW_HOST_DB=1` beside
the marker is NOT decided here: tests/test_backup_under_host_db_override.py.

Nothing here runs docker or starts a process: the commands run in this
process (the agent-surface harness; its seal is on every test of this file),
and docker, where the real proxy is allowed to run, is that harness's
recorder.
"""
from __future__ import annotations

import contextlib
import datetime as dt
import json
import logging
import os
import shutil
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import duckdb
import pytest

import trader.mmr_cli as cli
from agent_surface_harness import (PARSER, Docker, RecordingSdk, no_role_from_the_shell,  # noqa: F401 (fixtures)
                                   nothing_leaves_the_process, run_mmr)
from command_harness import catalogue, run_cli, sdk_over
from test_cli_buy_sell_dispatch import AUDIT, _at_the_broker, _TraderService
from test_repl_mode_prompt import _run_repl, _Sdk
from trader.container import Container
from trader.data.db_backup import run_backup
from trader.data.duckdb_store import SHADOWED_DB_MARKER

LIVE = 'the live trading database (container volume)'
HOST = 'a host-side database (not the live book)'
# No variable that keeps a DB-backed command on the host: the proxy decides.
NO_OPT_OUT = {'MMR_NO_CONTAINER_PROXY': None, 'MMR_ALLOW_HOST_DB': None, 'MMR_CONTAINER': None}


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


class DockerHost:
    """A machine whose stack runs in Docker, as `docker.sh up()` leaves it:
    `data/` carries the marker and a host-side database, `backups/` holds the
    container volume's three nightly recovery points."""

    def __init__(self, root: Path, monkeypatch):
        self.root, self.data, self.backups = root, root / 'data', root / 'backups'
        self.data.mkdir()
        volume = root / 'container-volume'
        volume.mkdir()
        _database(volume / 'mmr.duckdb', LIVE)
        for day in (5, 6, 7):
            assert run_backup(volume, self.backups, keep=7, timestamp=f'2026-12-0{day}T03-17-00')['complete']
        self.marker = self.data / SHADOWED_DB_MARKER
        self.marker.write_text('written by docker.sh up()')
        _database(self.data / 'mmr.duckdb', HOST)
        config = {'duckdb_path': str(self.data / 'mmr.duckdb')}
        monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(config=lambda: config)))

    def state(self) -> dict:
        """Everything under `backups/` and `data/`: every file's bytes and
        where every link points - to say that NOTHING changed."""
        found = {}
        for top in (self.backups, self.data):
            for path in sorted(top.rglob('*')):
                key = str(path.relative_to(self.root))
                if path.is_symlink():
                    found[key] = ('link', os.readlink(path))
                elif path.is_file():
                    found[key] = ('file', path.read_bytes())
                else:
                    found[key] = ('directory',)
        return found

    def snapshots(self) -> list:
        return sorted(path.name for path in self.backups.iterdir() if path.is_dir() and not path.is_symlink())

    def refusal(self) -> str:
        """The whole text, as the handler says it."""
        return (f'{self.data} carries the shadow marker {self.marker}: the live databases are in the container '
                f'volume that covers this path, not in this directory. Nothing was backed up and {self.backups} '
                f'was not touched. On a Docker install take the snapshot with `./docker.sh -B` (add a name for a '
                f'named one). Remove the marker only if this machine no longer runs the container at all.')


@pytest.fixture
def docker_host(tmp_path, monkeypatch):
    host = DockerHost(tmp_path, monkeypatch)
    assert host.snapshots() == [f'2026-12-0{day}T03-17-00_clean' for day in (5, 6, 7)]
    assert _label(host.backups / 'latest' / 'mmr.duckdb') == LIVE
    return host


# ── the four ways the command reaches the host handler ───────────────────────

@dataclass
class Told:
    status: object            # a one-shot command's exit status; True when the REPL was told to go on
    stdout: str
    asked: list               # what docker was asked
    handed_over: list         # commands started in the container


class NoRuntime(Docker):
    """A host with neither docker nor podman on PATH."""

    @contextlib.contextmanager
    def installed(self):
        with super().installed() as box, mock.patch.object(shutil, 'which', lambda name, *args, **kwargs: None):
            yield box


def _typed_in_the_repl(argv, capsys, monkeypatch) -> Told:
    """The real line dispatcher on a host without a Docker runtime."""
    for name in ('_json_mode', '_exit_code'):
        monkeypatch.setattr(cli, name, getattr(cli, name))       # dispatch leaves both changed
    monkeypatch.setattr(cli, '_interactive', True)               # as repl() sets it
    capsys.readouterr()
    with NoRuntime().installed() as docker:
        goes_on = cli._dispatch_repl(RecordingSdk(), PARSER.parse_args(argv), argv)
    return Told(goes_on, capsys.readouterr().out, docker.asked, docker.execs)


def _one_shot(docker: Docker, **variables):
    def run(argv, capsys, monkeypatch) -> Told:
        result = run_mmr(argv, RecordingSdk(), environ={**NO_OPT_OUT, **variables}, docker=docker)
        return Told(result.returncode, result.stdout, docker.asked, docker.execs)
    return run


WAYS = {
    'typed in the host REPL': lambda: _typed_in_the_repl,
    'one-shot with MMR_NO_CONTAINER_PROXY=1': lambda: _one_shot(Docker(), MMR_NO_CONTAINER_PROXY='1'),
    'one-shot with no docker on PATH': lambda: _one_shot(NoRuntime()),
    'one-shot with the container not running': lambda: _one_shot(Docker(running=False)),
}
FLAGS = {'automatic': ['--keep', '2'], 'named': ['--name', 'milestone']}


def _same_text(printed: str, expected: str) -> bool:
    """Rich breaks a long line where it likes; the words are what is compared."""
    return ''.join(printed.split()) == ''.join(expected.split())


@pytest.mark.parametrize('output', ['json', 'text'])
@pytest.mark.parametrize('kind', sorted(FLAGS))
@pytest.mark.parametrize('way', sorted(WAYS))
def test_every_way_the_command_reaches_the_host_handler_is_refused_and_backups_is_as_it_was(docker_host, way, kind,
                                                                                         output, capsys,
                                                                                         monkeypatch):
    argv = (['--json'] if output == 'json' else []) + ['data', 'backup', *FLAGS[kind]]
    before = docker_host.state()

    told = WAYS[way]()(argv, capsys, monkeypatch)

    assert docker_host.state() == before, 'the refused backup changed something under backups/ or data/'
    assert docker_host.snapshots() == [f'2026-12-0{day}T03-17-00_clean' for day in (5, 6, 7)]
    assert _label(docker_host.backups / 'latest' / 'mmr.duckdb') == LIVE
    assert told.handed_over == [], 'the command was started in the container'
    if output == 'json':
        assert json.loads(told.stdout) == {'success': False, 'message': docker_host.refusal()}
    else:
        assert _same_text(told.stdout, docker_host.refusal()), told.stdout
    if way == 'typed in the host REPL':
        assert told.status is True, 'the refusal ended the REPL session'
    else:
        assert told.status == 1, 'a refused backup must not look like one that ran'


def test_what_docker_is_asked_on_the_way_to_each_refusal(docker_host, capsys, monkeypatch):
    """The rows are different roads: the opt-out and the missing runtime ask
    docker nothing, a stopped container is found by asking."""
    asked = {way: WAYS[way]()(['data', 'backup'], capsys, monkeypatch).asked for way in sorted(WAYS)}

    assert asked['typed in the host REPL'] == []
    assert asked['one-shot with MMR_NO_CONTAINER_PROXY=1'] == []
    assert asked['one-shot with no docker on PATH'] == []
    (question,) = asked['one-shot with the container not running']
    assert question[:2] == [Docker.BINARY, 'ps'], 'the one thing asked is whether the container runs'


@pytest.mark.parametrize('kind', sorted(FLAGS))
def test_control_with_the_container_running_a_one_shot_command_is_the_containers_and_never_reaches_the_handler(
        docker_host, kind):
    """The fifth road, unchanged: the proxy hands the command to the container,
    where the directory is the volume. Nothing happens on the host."""
    docker = Docker()
    before = docker_host.state()

    run_mmr(['data', 'backup', *FLAGS[kind]], RecordingSdk(), environ=NO_OPT_OUT, docker=docker)

    (started, _), = docker.execs
    assert started[started.index('mmr-mmr-1') + 1:][-3 - len(FLAGS[kind]):] == ['mmr', 'data', 'backup', *FLAGS[kind]]
    assert docker_host.state() == before


@pytest.mark.parametrize('value', ['0', 'true', 'yes', '11', ' 1', '1 ', ''])
def test_only_the_stores_own_override_spelled_exactly_keeps_the_handler_from_refusing(docker_host, value):
    """The handler asks the store's question and takes its answer: anything
    but exactly `1` is no override there, so it is none here."""
    before = docker_host.state()

    result = run_mmr(['--json', 'data', 'backup'], RecordingSdk(),
                     environ={**NO_OPT_OUT, 'MMR_NO_CONTAINER_PROXY': '1', 'MMR_ALLOW_HOST_DB': value})

    assert result.returncode == 1 and json.loads(result.stdout)['success'] is False
    assert docker_host.state() == before


def test_the_refusal_says_where_the_snapshot_is_taken_and_sends_nobody_to_the_override(docker_host):
    """It names the directory and the marker, says that nothing was written,
    and gives the command that backs up the volume. It does not repeat the
    stores' "host DB anyway: MMR_ALLOW_HOST_DB=1": under that variable this
    command still writes into backups/ (the open decision). It names no
    `mmr` command, and none of the words a caller sorts replies by."""
    said = docker_host.refusal()

    assert said.startswith(f'{docker_host.data} carries the shadow marker {docker_host.data}/.db_in_container_volume')
    assert '`./docker.sh -B`' in said and 'Nothing was backed up' in said
    assert f'{docker_host.backups} was not touched' in said
    assert 'only if this machine no longer runs the container at all' in said
    assert 'MMR_ALLOW_HOST_DB' not in said and '`mmr ' not in said
    words = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection', 'reject', 'refus',
             'risk gate', 'margin', 'leverage')
    text = said.replace(str(docker_host.root), '')            # the test's own directory is not the message
    assert [word for word in words if word in text] == []


# ── where the directory IS the live one, nothing changed ─────────────────────

def _snapshot_named_latest(host) -> str:
    return (host.backups / 'latest').resolve().name


@contextlib.contextmanager
def _as_the_entry_point_logs():
    """`main()` silences logging for the process it is, so that stdout is the
    document only; the harness keeps that call from outliving the command."""
    logging.disable(logging.CRITICAL)
    try:
        yield
    finally:
        logging.disable(logging.NOTSET)


@pytest.mark.parametrize('way', sorted(WAYS))
def test_without_the_marker_the_backup_runs_as_it_always_did(docker_host, way, capsys, monkeypatch):
    """A non-Docker install: the host directory is the live one. A complete
    snapshot, `latest` moved to it, the older ones pruned to --keep."""
    docker_host.marker.unlink()

    with _as_the_entry_point_logs():
        told = WAYS[way]()(['--json', 'data', 'backup', '--keep', '2'], capsys, monkeypatch)

    document = json.loads(told.stdout)
    assert document['title'] == 'DB Backup' and document['data']['complete'] is True
    assert document['data']['latest_updated'] is True
    assert document['data']['pruned'] == ['2026-12-05T03-17-00_clean', '2026-12-06T03-17-00_clean']
    assert _snapshot_named_latest(docker_host) == document['data']['timestamp']
    assert _label(docker_host.backups / 'latest' / 'mmr.duckdb') == HOST
    assert told.status in (True, 0) and told.handed_over == []


@pytest.mark.parametrize('kind', sorted(FLAGS))
def test_inside_the_container_the_backup_runs_as_it_always_did(docker_host, kind):
    """In the container the same path is the volume: it covers the marker, so
    there is none beside the databases - and this IS the nightly job."""
    docker_host.marker.unlink()
    docker = Docker(inside_container=True)

    with _as_the_entry_point_logs():
        result = run_mmr(['--json', 'data', 'backup', *FLAGS[kind]], RecordingSdk(), environ=NO_OPT_OUT,
                         docker=docker)

    document = json.loads(result.stdout)
    assert result.returncode == 0 and document['data']['complete'] is True
    assert document['data']['latest_updated'] is (kind == 'automatic')
    assert (docker_host.backups / document['data']['timestamp'] / 'mmr.duckdb').is_file()
    assert docker.asked == [] and docker.execs == []


# ── the real REPL ─────────────────────────────────────────────────────────────

def test_in_the_real_repl_the_refusal_is_one_line_of_the_session_not_its_end(docker_host, tmp_path, monkeypatch,
                                                                             capsys):
    """The whole loop on a pipe: the command typed twice, then a third line,
    then Ctrl-D. A handler that raised SystemExit here - as this one does for
    a one-shot run - would have ended the operator's session at the first."""
    before = docker_host.state()
    home = tmp_path / 'home'
    home.mkdir()
    capsys.readouterr()

    with Docker(running=False).installed() as docker:
        drawn = _run_repl(_Sdk('paper'), 'data backup\rdata backup --name milestone\rhelp\r\x04', home, monkeypatch)
    assert not docker.execs

    printed = capsys.readouterr().out                        # what the three commands said
    assert ''.join(printed.split()).count(''.join(docker_host.refusal().split())) == 2, printed
    assert printed.rindex('carries the shadow marker') < printed.index('usage:'), 'the third line was not run'
    assert drawn.count('[paper] [I] mmr>') >= 4 and 'Goodbye.' in drawn, 'the session did not go on to its end'
    assert docker_host.state() == before


def test_a_running_container_takes_the_repl_backup_without_touching_the_shadow(docker_host, monkeypatch):
    before = docker_host.state()
    for variable in NO_OPT_OUT:
        monkeypatch.delenv(variable, raising=False)
    argv = ['data', 'backup', '--name', 'milestone']
    with Docker().installed() as docker:
        assert cli._dispatch_repl(RecordingSdk(), PARSER.parse_args(argv), argv)
    (command, _), = docker.execs
    assert command[-len(argv):] == argv
    assert '-i' not in command
    assert docker_host.state() == before


# ── exits: the commands that reduce a position are untouched ─────────────────

@pytest.fixture
def service(tmp_path):
    """`service(held)` -> `(mmr, trader)`: the production SDK over the real
    trader_service endpoint and the real coordinated Trader for a book of
    `held` AUDIT. Only the IB transport is the review fake."""
    from review.test_review_order_contract import _coordinated_trader
    from trader.trading.risk_gate import RiskGate, RiskLimits
    traders = []

    def build(held):
        home = tmp_path / f'trader{len(traders)}'
        home.mkdir()
        trader = _coordinated_trader(home, held=held)
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
        trader.startup_time = dt.datetime.now()
        trader.universe_accessor = catalogue((AUDIT,))
        traders.append(trader)
        mmr, _ = sdk_over(_TraderService(trader))
        mmr.strategy_holdings = lambda con_id: []            # no strategy service in this stack
        return mmr, trader

    yield build
    for trader in traders:
        trader.order_tracker.close(timeout=1)
        journal = getattr(trader, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()


def _typed(argv):
    return lambda mmr: run_cli(mmr, argv.split(), json_mode=False, interactive=True)


def _closed(quantity, held):
    return lambda mmr: mmr.close_position('AUDIT', quantity=quantity, con_id=100, _pos_size=float(held))


# (the book, the exit as the operator makes it, what reaches the broker adapter)
EXITS = {
    'a plain close of a long': (100, _closed(None, 100), [('SELL', 100.0, 'MKT', None, 100)]),
    'a partial close of a long': (100, _closed(30, 100), [('SELL', 30.0, 'MKT', None, 100)]),
    'a cover of a short': (-100, _closed(None, -100), [('BUY', 100.0, 'MKT', None, 100)]),
    'a partial cover of a short': (-100, _typed('buy AUDIT --market --quantity 5'), [('BUY', 5.0, 'MKT', None, 100)]),
    'a market sell of part of a long': (100, _typed('sell AUDIT --market --quantity 5'),
                                        [('SELL', 5.0, 'MKT', None, 100)]),
    'a resting limit exit': (100, _typed('sell AUDIT --limit 12 --quantity 7'), [('SELL', 7.0, 'LMT', 12.0, 100)]),
    'an oversized close, clamped to the position': (100, _closed(250, 100), [('SELL', 100.0, 'MKT', None, 100)]),
}


@pytest.mark.parametrize('exit_', sorted(EXITS))
def test_an_exit_typed_after_the_refused_backup_reaches_the_broker_as_it_would_have_without_it(docker_host, service,
                                                                                            exit_, capsys):
    """R7 for this fix. The state it newly refuses in - the host CLI on a
    Docker install, the marker beside the configured database - is the state
    every `close` and `sell` typed on that host is in. Command line -> SDK ->
    RPC endpoint -> Trader -> broker adapter: the order after a refused
    `data backup` in the same session is the order of a session that never
    asked for one, and it is the order that was typed."""
    held, make, expected = EXITS[exit_]
    before = docker_host.state()

    mmr, trader = service(held)
    assert run_cli(mmr, ['data', 'backup'], json_mode=False, interactive=True) is True, 'the session ended'
    assert _same_text(capsys.readouterr().out, docker_host.refusal())
    make(mmr)

    control, untouched = service(held)
    make(control)

    assert _at_the_broker(trader) == _at_the_broker(untouched) == expected
    assert docker_host.state() == before
