"""`mmr data compact` refuses the host-side shadow of the container volume (BUG-380).

On a Docker install `~/.local/share/mmr/data` exists twice: inside the
container it IS the database volume; on the host it is a directory the volume
covers, which `docker.sh up()` marks with `.db_in_container_volume`. Every
store refuses to open a database beside that marker, and since BUG-108 so does
`mmr data backup`. `data compact` did not: it lists the `*.duckdb` files of
that directory and attaches them with a connection of its own, never through a
store. Its report then described the host's files as if they were the store
("nothing worth compacting" about a store it never looked at), and `--apply`
rebuilt whichever of them it judged worth it - not an empty stand-in, but a
database left there from before the Docker install (one that still carries
the index the store no longer wants) was rebuilt and swapped.

The container proxy keeps a one-shot `mmr data compact` away from the host
handler only while docker answers and the container is running. Every other
way reaches it (the rows of `WAYS`, the table of the backup's test): typed in
the host REPL, one-shot with `MMR_NO_CONTAINER_PROXY=1`, with no docker on
PATH, with the container stopped.

Since the fix the handler asks the stores' own question
(`duckdb_store._assert_not_shadowed`) before it looks at any file, and on a
shadowed directory says what the store says: failure, exit status 1, no
database opened, nothing in the directory changed - in report mode and with
`--apply`. In the REPL the session goes on. With the stores' override
(`MMR_ALLOW_HOST_DB=1`, exactly) it runs as it did; a directory without the
marker (the container, a non-Docker install) is unchanged.

Nothing here runs docker or starts a process: the commands run in this
process (the agent-surface harness), and docker, where the real proxy is
allowed to run, is that harness's recorder.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

import trader.mmr_cli as cli
from agent_surface_harness import (Docker, RecordingSdk, no_role_from_the_shell,  # noqa: F401 (fixtures)
                                   nothing_leaves_the_process, run_mmr)
from command_harness import run_cli
from test_backup_refuses_host_shadow import (EXITS, NO_OPT_OUT, WAYS, _as_the_entry_point_logs, _at_the_broker,
                                             _same_text, service)  # noqa: F401 (service is a fixture)
from trader.container import Container
from trader.data import duckdb_store
from trader.data.duckdb_store import SHADOWED_DB_MARKER

INDEX = 'idx_tick_data_symbol_date'           # the index the store no longer wants: a file carrying it is "worth it"


def _left_over_database(path: Path):
    """A database as an install from before the move to Docker left it in the
    host directory: the tick table with its old index."""
    con = duckdb.connect(str(path))
    con.execute("""CREATE TABLE tick_data(symbol VARCHAR NOT NULL, date TIMESTAMPTZ NOT NULL, open DOUBLE,
                   high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE, average DOUBLE, bar_count INTEGER,
                   bar_size VARCHAR, what_to_show INTEGER)""")
    con.execute(f'CREATE INDEX {INDEX} ON tick_data(symbol, date)')
    con.execute("""INSERT INTO tick_data
                   SELECT CAST(9000 - (i % 7) AS VARCHAR), TIMESTAMPTZ '2026-01-05 14:30:00+00' + INTERVAL (i) MINUTE,
                          100.0, 101.0, 99.0, 100.5, 1000, NULL, 0, '1 min', 0
                   FROM range(500) r(i)""")
    con.close()


class Opened:
    """Every `duckdb.connect` made while it is installed."""

    def __init__(self, monkeypatch):
        self.paths = []
        real = duckdb.connect

        def connect(*args, **kwargs):
            self.paths.append(args[0] if args else kwargs.get('database', ':memory:'))
            return real(*args, **kwargs)

        monkeypatch.setattr(duckdb, 'connect', connect)


class DockerHost:
    """A machine whose stack runs in Docker, as `docker.sh up()` leaves it:
    `data/` carries the marker, the empty stand-in for the trading database
    and a history database left over from before the move."""

    def __init__(self, root: Path, monkeypatch):
        self.root, self.data = root, root / 'data'
        self.data.mkdir()
        self.marker = self.data / SHADOWED_DB_MARKER
        self.marker.write_text('written by docker.sh up()')
        self.stand_in = self.data / 'mmr.duckdb'
        duckdb.connect(str(self.stand_in)).close()
        self.left_over = self.data / 'mmr_history.duckdb'
        _left_over_database(self.left_over)
        config = {'duckdb_path': str(self.stand_in)}
        monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(config=lambda: config)))
        monkeypatch.setattr(duckdb_store, '_shadow_warned', set())     # the stores' once-only warning, per test
        self.opened = Opened(monkeypatch)

    def state(self) -> dict:
        """Every file under `data/` with its bytes - to say that NOTHING changed."""
        return {path.name: path.read_bytes() for path in sorted(self.data.iterdir())}

    def refusal(self) -> str:
        """The whole text: the store's own, as every other database command gives it."""
        return (f'{self.stand_in} is not the live database.\n'
                f'This directory is shadowed by the Docker volume mmr_db_data, so the DuckDB '
                f'the services actually read lives INSIDE the container. Reading it here '
                f'returns empty results rather than an error, which is why this refuses.\n'
                f'  interactive:  ./docker.sh -e   then run mmr in the container\n'
                f'  one-shot:     docker exec -u trader -w /home/trader/mmr mmr-mmr-1 mmr <command>\n'
                f'  host DB anyway (separate data, not the live book): MMR_ALLOW_HOST_DB=1')


@pytest.fixture
def docker_host(tmp_path, monkeypatch):
    return DockerHost(tmp_path, monkeypatch)


MODES = {'report': [], 'apply': ['--apply'], 'apply, old file discarded': ['--apply', '--discard-old'],
         'one named file': ['--apply', '--db', 'mmr_history.duckdb']}


# ── the four ways the command reaches the host handler ───────────────────────

@pytest.mark.parametrize('output', ['json', 'text'])
@pytest.mark.parametrize('mode', sorted(MODES))
@pytest.mark.parametrize('way', sorted(WAYS))
def test_every_way_the_command_reaches_the_host_handler_is_refused_and_no_database_is_opened(docker_host, way, mode,
                                                                                          output, capsys,
                                                                                          monkeypatch):
    argv = (['--json'] if output == 'json' else []) + ['data', 'compact', *MODES[mode]]
    before = docker_host.state()

    told = WAYS[way]()(argv, capsys, monkeypatch)

    assert docker_host.opened.paths == [], 'a database of the shadowed directory was opened'
    assert docker_host.state() == before, 'the refused command changed something under data/'
    assert told.handed_over == [], 'the command was started in the container'
    if output == 'json':
        assert json.loads(told.stdout) == {'success': False, 'message': docker_host.refusal()}
    else:
        assert _same_text(told.stdout, docker_host.refusal()), told.stdout
    if way == 'typed in the host REPL':
        assert told.status is True, 'the refusal ended the REPL session'
    else:
        assert told.status == 1, 'a refused compaction must not look like a report on the store'


def test_the_refusal_is_recorded_in_the_exit_status_of_a_session_too(docker_host, monkeypatch, capsys):
    """The handler by itself, as the dispatcher calls it: it returns (a
    SystemExit would end the operator's REPL) and the failure is in the
    process's exit code."""
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setattr(cli, '_interactive', True)

    cli._handle_data_compact(SimpleNamespace(apply=True, discard_old=False, db=None))

    assert cli._exit_code == 1
    assert json.loads(capsys.readouterr().out) == {'success': False, 'message': docker_host.refusal()}
    assert docker_host.opened.paths == []


def test_the_refusal_comes_before_the_question_which_files_there_are(docker_host, capsys, monkeypatch):
    """`--db` naming a file the host directory does not hold used to answer
    "no such database ... (have: mmr.duckdb, mmr_history.duckdb)": a list of
    the stand-ins as if they were the store's files. The directory is refused
    before it is listed."""
    told = WAYS['one-shot with MMR_NO_CONTAINER_PROXY=1']()(
        ['--json', 'data', 'compact', '--db', 'mmr_backtests.duckdb'], capsys, monkeypatch)

    assert json.loads(told.stdout) == {'success': False, 'message': docker_host.refusal()}
    assert told.status == 1


def test_the_refusal_is_the_stores_own_and_carries_no_filing_word(docker_host):
    """ONE definition of "shadowed" and one text: the message is what a store
    raises for the same path, word for word. That text says "this refuses";
    it is the reply of a storage command and of every other database command
    on this host, and no caller files an order's reply by it. None of the
    other words a caller sorts replies by is in it."""
    with pytest.raises(duckdb_store.ShadowedDatabaseError) as raised:
        duckdb_store._assert_not_shadowed(str(docker_host.stand_in))
    said = docker_host.refusal()

    assert str(raised.value) == said
    words = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection', 'reject',
             'risk gate', 'margin', 'leverage')
    text = said.replace(str(docker_host.root), '')            # the test's own directory is not the message
    assert [word for word in words if word in text] == []


# ── where the command runs as it always did ──────────────────────────────────

@pytest.mark.parametrize('value', ['0', 'true', 'yes', '11', ' 1', '1 ', ''])
def test_only_the_stores_own_override_spelled_exactly_keeps_the_handler_from_refusing(docker_host, value):
    before = docker_host.state()

    result = run_mmr(['--json', 'data', 'compact', '--apply'], RecordingSdk(),
                     environ={**NO_OPT_OUT, 'MMR_NO_CONTAINER_PROXY': '1', 'MMR_ALLOW_HOST_DB': value})

    assert result.returncode == 1 and json.loads(result.stdout)['success'] is False
    assert docker_host.state() == before and docker_host.opened.paths == []


def test_with_the_override_the_report_is_of_the_host_files_as_before(docker_host):
    before = docker_host.state()

    with _as_the_entry_point_logs():
        result = run_mmr(['--json', 'data', 'compact'], RecordingSdk(),
                         environ={**NO_OPT_OUT, 'MMR_NO_CONTAINER_PROXY': '1', 'MMR_ALLOW_HOST_DB': '1'})

    document = json.loads(result.stdout)
    assert result.returncode == 0 and document['success'] is True and document['applied'] is False
    assert [row['db'] for row in document['data']] == ['mmr.duckdb', 'mmr_history.duckdb']
    assert [row['worth_compacting'] for row in document['data']] == [False, True]
    assert docker_host.state() == before


def test_with_the_override_the_stores_notice_says_once_that_these_are_not_the_live_files(docker_host):
    """The one thing the override run gained: asked the stores' question, the
    command now carries the stores' answer to the override - one line on
    stderr (stdout stays the one document) naming the path as host-side."""
    with _as_the_entry_point_logs():
        result = run_mmr(['--json', 'data', 'compact'], RecordingSdk(),
                         environ={**NO_OPT_OUT, 'MMR_NO_CONTAINER_PROXY': '1', 'MMR_ALLOW_HOST_DB': '1'})

    assert json.loads(result.stdout)['success'] is True
    assert result.stderr.count('MMR_ALLOW_HOST_DB=1') == 1 and 'NOT the live database' in result.stderr
    assert str(docker_host.stand_in) in result.stderr


def test_with_the_override_apply_rebuilds_the_host_file_that_is_worth_it_as_before(docker_host):
    with _as_the_entry_point_logs():
        result = run_mmr(['--json', 'data', 'compact', '--apply'], RecordingSdk(),
                         environ={**NO_OPT_OUT, 'MMR_NO_CONTAINER_PROXY': '1', 'MMR_ALLOW_HOST_DB': '1'})

    document = json.loads(result.stdout)
    rows = {row['db']: row for row in document['data']}
    assert result.returncode == 0 and document['applied'] is True
    assert rows['mmr.duckdb']['compacted'] is False
    assert rows['mmr_history.duckdb']['compacted'] is True and rows['mmr_history.duckdb']['dropped_indexes'] == [INDEX]
    assert document['kept_old_files'] == [rows['mmr_history.duckdb']['old_file']]


@pytest.mark.parametrize('way', sorted(WAYS))
def test_without_the_marker_the_command_runs_as_it_always_did(docker_host, way, capsys, monkeypatch):
    """A non-Docker install: the host directory is the live one."""
    docker_host.marker.unlink()

    with _as_the_entry_point_logs():
        told = WAYS[way]()(['--json', 'data', 'compact', '--apply'], capsys, monkeypatch)

    document = json.loads(told.stdout)
    rows = {row['db']: row for row in document['data']}
    assert document['success'] is True and document['title'] == 'DB Compaction'
    assert rows['mmr_history.duckdb']['compacted'] is True and rows['mmr.duckdb']['compacted'] is False
    assert told.status in (True, 0) and told.handed_over == []


def test_inside_the_container_the_command_runs_as_it_always_did(docker_host):
    """In the container the same path is the volume: it covers the marker, so
    there is none beside the databases."""
    docker_host.marker.unlink()
    docker = Docker(inside_container=True)

    with _as_the_entry_point_logs():
        result = run_mmr(['--json', 'data', 'compact'], RecordingSdk(), environ=NO_OPT_OUT, docker=docker)

    document = json.loads(result.stdout)
    assert result.returncode == 0 and document['title'] == 'DB Usage'
    assert [row['db'] for row in document['data']] == ['mmr.duckdb', 'mmr_history.duckdb']
    assert docker.asked == [] and docker.execs == []


def test_control_with_the_container_running_a_one_shot_command_is_the_containers(docker_host):
    """The fifth road, unchanged: the proxy hands the command to the container,
    where the directory is the volume. Nothing happens on the host."""
    docker = Docker()
    before = docker_host.state()

    run_mmr(['data', 'compact', '--apply'], RecordingSdk(), environ=NO_OPT_OUT, docker=docker)

    (started, _), = docker.execs
    assert started[started.index('mmr-mmr-1') + 1:][-4:] == ['mmr', 'data', 'compact', '--apply']
    assert docker_host.state() == before and docker_host.opened.paths == []


# ── exits: the commands that reduce a position are untouched ─────────────────

@pytest.mark.parametrize('exit_', sorted(EXITS))
def test_an_exit_typed_after_the_refused_compaction_reaches_the_broker_as_it_would_have_without_it(
        docker_host, service, exit_, capsys):
    """The state this newly refuses in - the host CLI on a Docker install, the
    marker beside the configured database - is the state every `close` and
    `sell` typed on that host is in. The order after a refused `data compact
    --apply` in the same session is the order of a session that never asked
    for one, and it is the order that was typed."""
    held, make, expected = EXITS[exit_]
    before = docker_host.state()

    mmr, trader = service(held)
    assert run_cli(mmr, ['data', 'compact', '--apply'], json_mode=False, interactive=True) is True, \
        'the session ended'
    assert _same_text(capsys.readouterr().out, docker_host.refusal())
    make(mmr)

    control, untouched = service(held)
    make(control)

    assert _at_the_broker(trader) == _at_the_broker(untouched) == expected
    assert docker_host.state() == before
