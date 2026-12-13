"""docker.sh and the compose file around the trading database: clean, wipe, backup, seed.

The live trading database is a Docker named volume. Four shell functions and
one block of YAML decide whether it survives an operator's command, whether a
snapshot of it is taken when asked, and what an empty volume is filled with
before the services start:

  * `docker.sh -c` runs `compose down --rmi all --volumes`. The volume
    survives that for one reason: docker-compose.yml declares it
    `external: true` under a literal name, and docker.sh uses the same name.
  * `docker.sh -f` deletes host data AND the volume - after a typed DELETE.
  * `docker.sh -B` snapshots through the running container, or, with the
    stack down, through the offline tool mounted into a throw-away container.
  * `docker.sh -u` seeds an EMPTY volume from `backups/latest` before compose
    starts anything, and must never touch a volume that has databases.

None of it was tested (gap G115 / X06-D19..D22, D18): `external: true`
removed, the two volume names no longer matching, a wipe without the typed
DELETE, a seed that never seeds, a seed that restores over a populated volume
and the cron job's command changed to something that is not a backup all
passed every test that reads these files. The existing docker.sh harness runs
`up` with `seed_db_if_empty() { :; }`.

Nothing here runs docker. The functions are the REAL line ranges of
docker.sh, executed by bash with a fake `docker` first on PATH. The fake
keeps volumes as directories, applies compose's rule to `down --volumes`
(every volume the file declares and does not mark external is removed), runs
the volume probe's own shell text against the volume's directory, and runs
the offline snapshot tool for real - the same file docker.sh mounts - with
the container paths translated through the mounts the real compose file
declares. So a restore in these tests is a restore.
"""
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest
import yaml

from trader import mmr_cli as cli
from trader.data.db_backup import RESTORE_MARKER, run_backup

ROOT = Path(__file__).resolve().parents[1]
DOCKER_SH = ROOT / 'docker.sh'
COMPOSE = ROOT / 'docker-compose.yml'

pytestmark = pytest.mark.skipif(sys.platform == 'win32' or shutil.which('bash') is None, reason='bash scripts')

# ── the fake container runtime ───────────────────────────────────────────────

FAKE_DOCKER = r'''#!__PYTHON__
import json, os, re, shutil, subprocess, sys
from pathlib import Path
import yaml

SANDBOX = Path(os.environ['FAKE_DOCKER_SANDBOX'])
VOLUMES = SANDBOX / 'volumes'
argv = sys.argv[1:]
with (SANDBOX / 'calls.jsonl').open('a') as log:
    log.write(json.dumps(argv) + '\n')


def declared(compose):
    """{key: (volume name, external?)} exactly as the compose file states it."""
    document = yaml.safe_load(Path(compose).read_text())
    volumes = {}
    for key, spec in (document.get('volumes') or {}).items():
        spec = spec or {}
        volumes[key] = (spec.get('name') or 'mmr_' + key, bool(spec.get('external')))
    return document, volumes


def host_path(compose, container_path):
    """Where a path inside the mmr container lives outside it: its longest matching mount."""
    document, volumes = declared(compose)
    best = None
    for mount in document['services']['mmr']['volumes']:
        source, target = mount.split(':')[:2]
        if container_path == target or container_path.startswith(target.rstrip('/') + '/'):
            if best is None or len(target) > len(best[1]):
                best = (source, target)
    if best is None:
        return container_path
    source, target = best
    source = str(VOLUMES / volumes[source][0]) if source in volumes else source.replace('${HOME}', os.environ['HOME'])
    return source + container_path[len(target):]


if argv[:1] == ['ps']:
    pattern = next((a.split('=', 1)[1] for a in argv if a.startswith('name=')), '')
    containers = SANDBOX / 'containers'
    for line in containers.read_text().splitlines() if containers.exists() else []:
        cid, name, status = line.split()
        if (status == 'running' or '-a' in argv or '-aq' in argv) and re.search(pattern, name):
            print(cid)
elif argv[:1] == ['exec']:
    sys.exit(int(os.environ.get('FAKE_DOCKER_EXEC_STATUS', '0')))
elif argv[:1] == ['run']:
    volume = argv[argv.index('-v') + 1].split(':')[0]
    (VOLUMES / volume).mkdir(parents=True, exist_ok=True)          # docker creates a named volume on demand
    script = argv[argv.index('-c') + 1].replace('/v/', str(VOLUMES / volume) + '/')
    sys.exit(subprocess.run(['sh', '-c', script]).returncode)
elif argv[:1] == ['compose']:
    compose, rest = argv[argv.index('-f') + 1], argv[argv.index('-f') + 2:]
    if rest[:1] == ['run']:
        tool = rest[rest.index('-v') + 1].split(':')[0]
        arguments = rest[rest.index('/tmp/mmr_snapshot.py') + 1:]
        translated = [host_path(compose, a) if a.startswith('/home/trader') else a for a in arguments]
        sys.exit(subprocess.run([sys.executable, tool, *translated]).returncode)
    if rest[:1] == ['down'] and '--volumes' in rest:
        for name, external in declared(compose)[1].values():
            if not external:
                shutil.rmtree(VOLUMES / name, ignore_errors=True)
elif argv[:2] == ['volume', 'create']:
    (VOLUMES / argv[2]).mkdir(parents=True, exist_ok=True)
elif argv[:2] == ['volume', 'inspect']:
    sys.exit(0 if (VOLUMES / argv[2]).is_dir() else 1)
elif argv[:2] == ['volume', 'rm']:
    if not (VOLUMES / argv[2]).is_dir():
        sys.exit(1)
    shutil.rmtree(VOLUMES / argv[2])
'''

HARNESS = r'''
set -o errexit -o pipefail -o noclobber -o nounset
SRC="$1"; ACTION="$2"; SANDBOX="$3"
export HOME="$SANDBOX/home"
export FAKE_DOCKER_SANDBOX="$SANDBOX"
export PATH="$SANDBOX/bin:/usr/bin:/bin"
RUNTIME=docker
COMPOSE="docker compose"
BUILDDIR="$(cd "$(dirname "$SRC")"; pwd)"
MMR_DATA_DIR="${HOME}/.local/share/mmr"
BACKUP_NAME="${BACKUP_NAME:-}"

volume_line="$(grep -E '^MMR_DB_VOLUME=' "$SRC")"
if [ -z "$volume_line" ]; then echo "HARNESS: MMR_DB_VOLUME not found in $SRC" >&2; exit 3; fi
eval "$volume_line"
grace="$(grep -E '^STOP_GRACE_SECONDS=' "$SRC")"
eval "$grace"

check_env() { :; }
print_api_keys() { :; }
print_vnc_url() { :; }

extract() { sed -n "/^$1() {\$/,/^}\$/p" "$SRC"; }
for fn in _human_size _stop_and_remove _stack_is_up _remove_mmr_dependents up _snapshot_tool backup \
          seed_db_if_empty clean force_clean; do
    body="$(extract "$fn")"
    if [ -z "$body" ]; then echo "HARNESS: $fn() not found in $SRC" >&2; exit 3; fi
    eval "$body"
done
"$ACTION"
'''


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


def _volume_name(script: Path = DOCKER_SH) -> str:
    line, = [line for line in script.read_text().splitlines() if line.startswith('MMR_DB_VOLUME=')]
    return line.split('=', 1)[1].strip('"')


class Host:
    """A machine with no docker on it: a home directory, the fake runtime's
    volumes, and a record of every `docker` call the script made."""

    def __init__(self, sandbox: Path, script: Path = DOCKER_SH):
        self.sandbox, self.script = sandbox, script
        self.home = sandbox / 'home'
        self.share = self.home / '.local' / 'share' / 'mmr'
        self.backups = self.share / 'backups'
        (sandbox / 'bin').mkdir(parents=True)
        self.share.mkdir(parents=True)
        fake = sandbox / 'bin' / 'docker'
        fake.write_text(FAKE_DOCKER.replace('__PYTHON__', sys.executable))
        fake.chmod(0o755)
        (sandbox / 'harness.sh').write_text(HARNESS)
        self.volume = sandbox / 'volumes' / _volume_name(script)      # the one docker.sh means

    def compose_volume(self) -> Path:
        """The directory behind the volume the COMPOSE file mounts at the data path."""
        document = yaml.safe_load((self.script.parent / 'docker-compose.yml').read_text())
        return self.sandbox / 'volumes' / document['volumes']['mmr_db_data']['name']

    def populate(self, label='the live trading database'):
        self.volume.mkdir(parents=True, exist_ok=True)
        _database(self.volume / 'mmr.duckdb', label)
        with sqlite3.connect(self.volume / 'mmr.duckdb.execution.sqlite3') as journal:
            journal.execute('CREATE TABLE execution_intents (intent_id TEXT)')
            journal.execute("INSERT INTO execution_intents VALUES ('open-1')")
        journal.close()

    def running(self, *names):
        (self.sandbox / 'containers').write_text(''.join(f'c{i} {name} running\n' for i, name in enumerate(names)))

    def run(self, action, *, stdin='', env=None):
        process = subprocess.Popen(['bash', str(self.sandbox / 'harness.sh'), str(self.script), action,
                                    str(self.sandbox)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   stderr=subprocess.STDOUT, text=True, start_new_session=True,
                                   env={**os.environ, **(env or {})})
        try:
            output, _ = process.communicate(stdin, timeout=120)
        finally:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
        return process.returncode, output

    def calls(self):
        log = self.sandbox / 'calls.jsonl'
        return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []

    def files(self, directory: Path) -> dict:
        return {str(path.relative_to(directory)): path.read_bytes()
                for path in sorted(directory.rglob('*')) if path.is_file()} if directory.exists() else {}


@pytest.fixture
def host(tmp_path):
    return Host(tmp_path)


# ── the one block of YAML ────────────────────────────────────────────────────

def test_the_trading_database_volume_is_external_and_is_the_volume_docker_sh_names():
    """`external: true` is what stops `down --volumes` deleting it; the shared
    literal name is what makes docker.sh create, probe, seed and (only under
    -f) remove the SAME volume the services read."""
    volume = yaml.safe_load(COMPOSE.read_text())['volumes']['mmr_db_data']

    assert volume.get('external') is True, 'compose would delete the trading database on `docker.sh -c`'
    assert volume['name'] == 'mmr_mmr_db_data' == _volume_name()
    assert '$' not in volume['name'], 'the name must be literal: an unset variable would swap the database'


def test_the_databases_live_in_that_volume_and_the_backups_on_the_host():
    document = yaml.safe_load(COMPOSE.read_text())
    mounts = dict(mount.split(':')[:2][::-1] for mount in document['services']['mmr']['volumes'])

    assert mounts['/home/trader/.local/share/mmr/data'] == 'mmr_db_data'
    assert mounts['/home/trader/.local/share/mmr'] == '${HOME}/.local/share/mmr', (
        'backups/ must be a host directory: a snapshot kept in the volume is lost with the volume')
    assert set(document['volumes']) == {'mmr_db_data'}, 'a second declared volume needs its own decision here'


# ── docker.sh -c ─────────────────────────────────────────────────────────────

def test_clean_takes_everything_down_and_the_trading_database_is_still_there(host):
    host.populate()
    before = host.files(host.volume)

    status, output = host.run('clean')

    assert status == 0, output
    assert host.files(host.volume) == before and before, 'docker.sh -c deleted the trading database'
    assert _label(host.volume / 'mmr.duckdb') == 'the live trading database'
    calls = host.calls()
    assert ['compose', '-f', str(COMPOSE), 'down', '--rmi', 'all', '--volumes'] in calls
    assert not [call for call in calls if call[:2] == ['volume', 'rm']]


def test_without_the_external_line_the_same_command_deletes_it(tmp_path):
    """Why the line is load-bearing, on a copy of the two files with it
    removed (the fake runtime applies compose's rule; verified against real
    compose 2026-07-24 per the comment in docker-compose.yml)."""
    build = tmp_path / 'build'
    build.mkdir()
    shutil.copyfile(DOCKER_SH, build / 'docker.sh')
    text = COMPOSE.read_text()
    assert text.count('    external: true\n') == 1
    (build / 'docker-compose.yml').write_text(text.replace('    external: true\n', ''))
    host = Host(tmp_path / 'sandbox', build / 'docker.sh')
    host.populate()

    status, output = host.run('clean')

    assert status == 0, output
    assert not host.volume.exists()


# ── docker.sh -f ─────────────────────────────────────────────────────────────

def _everything(host):
    host.populate()
    (host.share / 'logs').mkdir()
    (host.share / 'logs' / 'trader_service.log').write_text('pulse')
    host.backups.mkdir()
    (host.backups / 'note').write_text('the recovery points live here')
    return host.files(host.volume), host.files(host.share)


@pytest.mark.parametrize('typed', ['', 'n', 'yes', 'delete', 'DELET', 'DELETE!', 'DELETE it'])
def test_a_wipe_needs_the_typed_word_and_anything_else_keeps_host_data_and_the_database(host, typed):
    volume, share = _everything(host)

    status, output = host.run('force_clean', stdin=typed + '\n')

    assert status == 0, output
    assert host.files(host.volume) == volume and host.files(host.share) == share
    assert 'Keeping host data + DuckDB volume' in output
    assert not [call for call in host.calls() if call[:2] == ['volume', 'rm']]


def test_the_typed_word_wipes_host_data_and_the_database_and_says_what_it_will_take(host):
    _everything(host)

    status, output = host.run('force_clean', stdin='DELETE\n')

    assert status == 0, output
    assert not host.volume.exists() and not host.share.exists()
    assert ['volume', 'rm', 'mmr_mmr_db_data'] in host.calls()
    asked = output[:output.index('Removing')]
    assert 'WIPE HOST DATA + TRADING DATABASE?' in asked and 'volume mmr_mmr_db_data' in asked
    assert str(host.share) in asked and 'NOT recoverable' in asked


def test_the_keep_data_switch_wipes_nothing_and_asks_nothing(host):
    volume, share = _everything(host)

    status, output = host.run('force_clean', stdin='DELETE\n', env={'MMR_FORCE_CLEAN_KEEP_DATA': '1'})

    assert status == 0, output
    assert host.files(host.volume) == volume and host.files(host.share) == share
    assert 'WIPE' not in output


# ── docker.sh -B ─────────────────────────────────────────────────────────────

@pytest.mark.parametrize('name, expected', [
    ('', ['exec', 'mmr-mmr-1', 'mmr', 'data', 'backup', '--keep', '30']),
    ('before_upgrade', ['exec', 'mmr-mmr-1', 'mmr', 'data', 'backup', '--name', 'before_upgrade']),
])
def test_with_the_stack_up_the_snapshot_is_taken_by_the_cli_inside_the_container(host, name, expected):
    host.populate()
    host.running('mmr-ib-gateway-1', 'mmr-mmr-1')

    status, output = host.run('backup', env={'BACKUP_NAME': name})

    assert status == 0 and 'Backup complete' in output, output
    calls = host.calls()
    assert expected in calls
    assert not [call for call in calls if call[:1] == ['compose']], 'the offline tool was run beside a live stack'
    parsed = cli.build_parser().parse_args(expected[2 + 1:])          # what the container is asked to run
    assert parsed.command == 'data' and parsed.data_action == 'backup'
    assert (parsed.keep, parsed.name) == ((7, 'before_upgrade') if name else (30, None))


def test_a_backup_that_fails_inside_the_container_fails_the_command(host):
    host.populate()
    host.running('mmr-mmr-1')

    status, output = host.run('backup', env={'FAKE_DOCKER_EXEC_STATUS': '1'})

    assert status != 0 and 'Backup complete' not in output


@pytest.mark.parametrize('name', ['', 'before_upgrade'])
def test_with_the_stack_down_the_offline_tool_snapshots_the_volume_into_the_hosts_backups(host, name):
    host.populate()

    status, output = host.run('backup', env={'BACKUP_NAME': name})

    assert status == 0 and 'Backup complete' in output, output
    snapshot, = [path for path in host.backups.iterdir() if path.is_dir() and not path.is_symlink()]
    assert sorted(path.name for path in snapshot.iterdir()) == ['manifest.json', 'mmr.duckdb',
                                                                 'mmr.duckdb.execution.sqlite3']
    assert _label(snapshot / 'mmr.duckdb') == 'the live trading database'
    manifest = json.loads((snapshot / 'manifest.json').read_text())
    assert manifest['complete'] is True and manifest['manual'] is bool(name)
    if name:
        assert snapshot.name == 'before_upgrade' and not (host.backups / 'latest').exists()
    else:
        assert snapshot.name.endswith('_clean') and (host.backups / 'latest').resolve() == snapshot.resolve()
    tool, = [call for call in host.calls() if call[:1] == ['compose']]
    assert tool[tool.index('-v') + 1] == f'{ROOT}/trader/data/db_backup.py:/tmp/mmr_snapshot.py:ro'
    assert ['--rm', '--no-deps', '--entrypoint', 'python'] == tool[4:8], 'no service and no gateway may be started'
    assert not [call for call in host.calls() if call[:1] == ['exec']]


def test_with_the_stack_down_a_database_that_cannot_be_copied_fails_the_command(host):
    host.populate()
    (host.volume / 'mmr_history.duckdb').write_bytes(b'not a duckdb file at all' * 50)

    status, output = host.run('backup')

    assert status != 0 and 'Backup complete' not in output
    assert not (host.backups / 'latest').exists()


# ── docker.sh -u: an empty volume is seeded, a populated one never touched ───

def _recovery_point(host, label='last night\'s snapshot'):
    source = host.sandbox / 'as-it-was'
    source.mkdir()
    _database(source / 'mmr.duckdb', label)
    with sqlite3.connect(source / 'mmr.duckdb.execution.sqlite3') as journal:
        journal.execute('CREATE TABLE execution_intents (intent_id TEXT)')
        journal.execute("INSERT INTO execution_intents VALUES ('in-the-snapshot')")
    journal.close()
    summary = run_backup(source, host.backups, timestamp='2026-12-09T03-17-00')
    assert summary['complete'] and (host.backups / 'latest').exists()


def _restores(host):
    return [call for call in host.calls() if call[:1] == ['compose'] and 'restore' in call]


def test_an_empty_volume_is_seeded_from_the_latest_snapshot_and_marked_for_reconciliation(host):
    _recovery_point(host)
    host.volume.mkdir(parents=True)

    status, output = host.run('seed_db_if_empty')

    assert status == 0, output
    assert sorted(path.name for path in host.volume.iterdir() if not path.name.startswith('.')) == [
        RESTORE_MARKER, 'mmr.duckdb', 'mmr.duckdb.execution.sqlite3']
    assert _label(host.volume / 'mmr.duckdb') == "last night's snapshot"
    assert json.loads((host.volume / RESTORE_MARKER).read_text())['snapshot_id'] == '2026-12-09T03-17-00_clean'
    assert 'is empty' in output and 'Opening trades remain blocked until broker reconciliation' in output
    assert len(_restores(host)) == 1
    assert host.volume == host.compose_volume(), 'docker.sh seeded a volume the services do not mount'


def test_a_volume_that_has_databases_is_never_seeded_over(host):
    _recovery_point(host)
    host.populate('the live trading database')
    before = host.files(host.volume)

    status, output = host.run('seed_db_if_empty')

    assert status == 0, output
    assert host.files(host.volume) == before, 'live data was touched'
    assert _restores(host) == [], 'a restore was attempted over a populated volume'
    assert 'seeding' not in output


@pytest.mark.parametrize('only', ['mmr.duckdb', 'mmr_history.duckdb', 'mmr.duckdb.execution.sqlite3', 'x.sqlite3'])
def test_any_one_database_file_makes_the_volume_populated(host, only):
    _recovery_point(host)
    host.volume.mkdir(parents=True)
    (host.volume / only).write_bytes(b'whatever it holds, it is not ours to replace')

    status, output = host.run('seed_db_if_empty')

    assert status == 0 and _restores(host) == [], output
    assert host.files(host.volume) == {only: b'whatever it holds, it is not ours to replace'}


@pytest.mark.parametrize('latest', ['missing', 'dangling'])
def test_today_an_empty_volume_with_no_usable_snapshot_is_left_empty_without_a_word(host, latest):
    """PIN of today's behaviour (gap G85, owner decisions 17 and 23), not a
    requirement: no restore, no marker, no message - the stack then starts on
    empty journals."""
    host.volume.mkdir(parents=True)
    host.backups.mkdir()
    if latest == 'dangling':
        (host.backups / 'latest').symlink_to('2026-12-01T03-17-00_clean')

    status, output = host.run('seed_db_if_empty')

    assert status == 0 and output.strip() == ''
    assert list(host.volume.iterdir()) == [] and _restores(host) == []
    assert not [call for call in host.calls() if call[:1] == ['run']], 'the volume is not even looked at'


@pytest.mark.parametrize('sidecar', ['mmr.duckdb.execution.sqlite3-wal', 'mmr.duckdb.wal'])
def test_a_volume_that_still_holds_a_lost_databases_log_is_not_seeded_onto_it(host, sidecar):
    _recovery_point(host)
    host.volume.mkdir(parents=True)
    (host.volume / sidecar).write_bytes(b'left by an unclean stop')

    host.run('seed_db_if_empty')

    restored = sorted(path.name for path in host.volume.iterdir() if path.suffix in ('.duckdb', '.sqlite3'))
    assert restored == [], f'databases were restored beside the stale {sidecar}: {restored}'


@pytest.mark.parametrize('action', ['seed_db_if_empty', 'up'])
@pytest.mark.parametrize('sidecar', ['mmr.duckdb.execution.sqlite3-wal', 'mmr.duckdb.execution.sqlite3-journal',
                                     'mmr.duckdb.wal'])
def test_a_seed_refused_for_a_lost_databases_log_stops_up_and_says_which_file_to_move(host, action, sidecar):
    """BUG-84, through the shell. The probe still calls such a volume empty -
    it has to: a volume it called populated would be started as it is, on no
    journal at all, with a usable snapshot one line away. So the restore is
    attempted, refuses, and `up` stops there: nothing is restored, nothing is
    reported as done, no service is started, and the operator is told which
    file is in the way."""
    _recovery_point(host)
    host.volume.mkdir(parents=True)
    (host.volume / sidecar).write_bytes(b'left by an unclean stop')

    status, output = host.run(action)

    assert status != 0, output
    assert 'is empty' in output and len(_restores(host)) == 1, 'the restore was not even attempted'
    assert f'{host.volume / sidecar}' in output and 'Nothing was restored' in output
    assert 'Seed complete' not in output and 'Containers started' not in output
    assert not [call for call in host.calls() if call[:1] == ['compose'] and call[-2:] == ['up', '-d']], (
        'the services were started on a volume the seed refused to fill')
    assert host.files(host.volume) == {sidecar: b'left by an unclean stop'}, 'a refused seed changed the volume'


def test_up_on_a_lost_volume_creates_it_seeds_it_and_only_then_starts_the_services(host):
    """The order `up` runs the real pieces in (the existing harness replaces
    the seed with a no-op)."""
    _recovery_point(host)

    status, output = host.run('up')

    assert status == 0, output
    calls = host.calls()

    def position(predicate):
        return next(index for index, call in enumerate(calls) if predicate(call))

    created = position(lambda call: call[:3] == ['volume', 'create', 'mmr_mmr_db_data'])
    probed = position(lambda call: call[:1] == ['run'] and 'mmr_mmr_db_data:/v' in call)
    restored = position(lambda call: call[:1] == ['compose'] and 'restore' in call)
    started = position(lambda call: call[:1] == ['compose'] and call[-2:] == ['up', '-d'])
    assert created < probed < restored < started
    assert _label(host.volume / 'mmr.duckdb') == "last night's snapshot" and (host.volume / RESTORE_MARKER).exists()
    assert (host.share / 'data' / '.db_in_container_volume').exists(), 'the host shadow directory was not marked'


def test_up_on_a_populated_volume_leaves_it_alone(host):
    _recovery_point(host)
    host.populate()
    before = host.files(host.volume)

    status, output = host.run('up')

    assert status == 0, output
    assert host.files(host.volume) == before and _restores(host) == []


@pytest.mark.parametrize('action', ['seed_db_if_empty', 'up'])
def test_a_seed_that_fails_is_not_reported_as_done_and_no_service_is_started_after_it(host, action):
    """The snapshot `latest` names no longer verifies - one database was
    damaged after it was taken - so the restore refuses it. A stack started
    after that runs on a volume with no database and no marker: empty
    journals, the book read as flat, nothing to say that reconciliation is
    owed."""
    _recovery_point(host)
    with ((host.backups / 'latest').resolve() / 'mmr.duckdb').open('r+b') as damaged:
        damaged.seek(100)
        damaged.write(b'\xff\xfe\xfd')

    status, output = host.run(action)

    assert status != 0, output
    assert 'backup checksum mismatch: mmr.duckdb' in output
    assert 'Seed complete' not in output and 'Containers started' not in output
    assert len(_restores(host)) == 1
    assert not [call for call in host.calls() if call[:1] == ['compose'] and call[-2:] == ['up', '-d']], (
        'the services were started on a volume the seed could not fill')
    assert [path.name for path in host.volume.iterdir() if not path.name.startswith('.')] == [], (
        'a failed seed left something in the volume')


# ── the job that takes the nightly snapshot ──────────────────────────────────

@pytest.mark.parametrize('template', ['pycron.yaml', 'no_docker_pycron.yaml'])
def test_the_scheduled_db_backup_job_runs_the_backup_handler_keeping_seven(template, monkeypatch):
    document = yaml.safe_load((ROOT / 'config_defaults' / template).read_text())
    job, = [job for job in document['jobs'] if job['name'] == 'db_backup']
    words = job['arguments'].split()
    assert job['command'] == 'python3' and words[:2] == ['-m', 'trader.mmr_cli']

    parsed = cli.build_parser().parse_args(words[2:])
    reached = []
    monkeypatch.setattr(cli, '_handle_data_backup', lambda args: reached.append((args.keep, args.name)))
    for other in ('_handle_data_summary', '_handle_data_compact', '_handle_data_refresh', '_handle_data_status'):
        monkeypatch.setattr(cli, other, lambda *args, other=other: pytest.fail(f'the db_backup job reached {other}'))
    cli._handle_data(parsed)

    assert reached == [(7, None)], f'`{job["arguments"]}` does not take the nightly snapshot'
    assert str(job['start']).split()[:2] == ['17', '22'], 'the schedule moved: re-read it against the sessions traded'
