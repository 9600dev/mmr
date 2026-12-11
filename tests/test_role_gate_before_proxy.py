"""Is the role gate asked at all? (G80, BUG-74)

``MMR_ROLE`` removes capabilities from a context: a proposer cannot approve, an
approver cannot propose, an unknown role can do nothing. WHICH commands each role
is refused is another file's subject (tests/test_role_gate.py; the full matrix is
G01). This file is about whether the refusal is ever reached.

On a Docker install it is not, for the commands that matter. ``main()`` hands every
DB-backed command to the container (``docker exec ... mmr <argv>``) BEFORE dispatch,
where the gate lives, and the docker argv forwards no environment - so the
in-container CLI has no ``MMR_ROLE`` and runs as operator. ``MMR_ROLE=proposer mmr
approve 3`` approves.

Everything goes through the real ``cli.main()``. The host is the one
tests/test_cli_container_proxy.py builds (a trader.yaml that names a DuckDB file,
the container-volume marker beside it, a docker binary that answers "running"),
with one difference: the two calls that WOULD start docker (``subprocess.Popen``
in ``_run_proxied``, ``os.execvp`` on a terminal) are recorders, so the argv the
code really builds is what is judged. The docker path is one that cannot exist.
Every ``_handle_*`` function and the SDK are recorders too: "reached a handler"
is then something a test can see, and nothing a handler does can happen.
"""
from __future__ import annotations

import ast
import inspect
import os
import shutil
import subprocess
import textwrap
from types import SimpleNamespace

import pytest

import trader.mmr_cli as cli
from agent_surface_harness import PARSER, RecordingSdk, Row, cli_rows, environment, run_mmr

DOCKER = '/nonexistent/wp29/docker'            # never a real binary, whatever gets past the fakes
CONTAINER = 'mmr-mmr-1'

# The roles a shell can be given besides the default. 'intern' stands for every
# string that names no role: it must be refused everything (fail closed).
ROLES = ('proposer', 'approver', 'intern')

# Answered by dispatch before the gate and before any handler: they do nothing.
_NO_CAPABILITY = frozenset({'help', 'h', '?', 'exit', 'quit', 'q'})

# The commands main() re-executes in the container when the host database is the
# container volume's shadow - TODAY's set, written out. Deliberately not read from
# the code: a command that silently joins this set leaves the host-side gate, and
# one that leaves it reads the empty host database.
PROXIED_TODAY = frozenset({
    'approve', 'propose', 'proposals', 'reject',
    'strategies', 'strat',
    'session', 'group', 'universe', 'u', 'history', 'data',
    'backtest', 'bt', 'backtests', 'bts', 'bt-sweep', 'sweep', 'walk-forward',
    'portfolio-diff', 'pdiff', 'portfolio-risk', 'prisk',
})

BUG_74 = pytest.mark.xfail(strict=True, reason=(
    'BUG-74: on a Docker host a DB-backed command is re-executed in the container, with no '
    'environment, before the role gate is asked - it runs as operator whatever MMR_ROLE says'))


def _refused(role: str) -> list:
    """The rows the REAL gate refuses ``role`` - asked of the gate, so that this
    file follows whatever the matrix says and only checks that it is enforced."""
    with environment(MMR_ROLE=role):
        return [row for row in cli_rows()
                if row.command not in _NO_CAPABILITY
                and cli._role_allows(row.command, PARSER.parse_args(list(row.argv))) is not None]


REFUSED = [(role, row) for role in ROLES for row in _refused(role)]


# --------------------------------------------------------------------------- the host

class _Host:
    """What one `mmr` invocation did on the host, and the knobs of the install."""

    def __init__(self):
        self.execs: list = []            # every docker exec of the COMMAND: (argv, role in the client's environment)
        self.docker_calls: list = []     # docker ps / the proxy's own cleanup
        self.handlers: list = []         # names of the _handle_* functions that were entered
        self.sdk = RecordingSdk()
        self.in_container_status = 0

    def run(self, argv, *, role=None, tty=False, **variables):
        variables = {'MMR_ROLE': role, 'MMR_NO_CONTAINER_PROXY': None, 'MMR_ALLOW_HOST_DB': None,
                     'MMR_CONTAINER': None, **variables}
        return run_mmr(list(argv), self.sdk, tty=tty, environ=variables)


@pytest.fixture
def host(tmp_path, monkeypatch):
    """A host whose trader.yaml names a DuckDB file, with docker installed and the
    container running. ``host.marker`` is the file `docker.sh up()` drops beside the
    host-side stub: present = the live database is the container's (a Docker
    install), absent = the host's own."""
    box = _Host()
    data = tmp_path / 'data'
    data.mkdir()
    box.marker = data / '.db_in_container_volume'
    config = {'duckdb_path': str(data / 'mmr.duckdb')}
    from trader import container as container_module
    monkeypatch.setattr(container_module.Container, 'instance',
                        classmethod(lambda cls: SimpleNamespace(config=lambda: config)))
    monkeypatch.setattr(os.path, 'exists',
                        lambda path, _real=os.path.exists: False if path == '/.dockerenv' else _real(path))
    monkeypatch.setattr(shutil, 'which', lambda name: DOCKER if name == 'docker' else None)

    def docker_client(argv, *args, **kwargs):
        box.docker_calls.append(list(argv))
        return SimpleNamespace(stdout='abc123\n', returncode=0)

    class _Exec:
        def __init__(self, argv, *args, **kwargs):
            environment_handed = kwargs.get('env') if kwargs.get('env') is not None else os.environ
            box.execs.append((list(argv), environment_handed.get('MMR_ROLE')))

        def wait(self, timeout=None):
            return box.in_container_status

    def replace_process(file, argv):
        box.execs.append((list(argv), os.environ.get('MMR_ROLE')))
        raise SystemExit(0)                      # execvp does not return: the process IS docker now

    monkeypatch.setattr(subprocess, 'run', docker_client)
    monkeypatch.setattr(subprocess, 'Popen', _Exec)
    monkeypatch.setattr(os, 'execvp', replace_process)
    for name in dir(cli):
        if name.startswith('_handle_') and callable(getattr(cli, name)):
            monkeypatch.setattr(cli, name, lambda *a, _name=name, **k: box.handlers.append(_name))
    return box


def _role_in_container(exec_argv: list, client_role) -> str:
    """The role the in-container CLI will have for this `docker exec`: what docker's
    own `-e` options (the ones before the container name) deliver, else none - and
    no MMR_ROLE means operator. Normalised as the gate normalises it."""
    options = exec_argv[2:exec_argv.index(CONTAINER)]
    delivered = None
    for flag, value in zip(options, options[1:] + ['']):
        item = value if flag in ('-e', '--env') else flag[len('--env='):] if flag.startswith('--env=') else None
        if item == 'MMR_ROLE':
            delivered = client_role
        elif item is not None and item.startswith('MMR_ROLE='):
            delivered = item.split('=', 1)[1]
    return (delivered or 'operator').strip().lower()


def _command_handed_over(exec_argv: list) -> list:
    """The mmr argv a `docker exec` runs (what follows the last `mmr`)."""
    return exec_argv[len(exec_argv) - exec_argv[::-1].index('mmr'):]


# --------------------------------------------------------------------------- the property

def _installs():
    for role, row in REFUSED:
        label = f'{role}: {row.label}'
        yield pytest.param(role, row, False, False, id=f'{label} [host db]')
        marks = [BUG_74] if row.command in PROXIED_TODAY else []
        yield pytest.param(role, row, True, False, id=f'{label} [docker, pipe]', marks=marks)
        yield pytest.param(role, row, True, True, id=f'{label} [docker, terminal]', marks=marks)


@pytest.mark.parametrize('role,row,docker_install,terminal', list(_installs()))
def test_a_command_the_role_is_refused_never_runs(host, role, row: Row, docker_install, terminal):
    """For EVERY role other than operator and EVERY command the gate refuses it, on a
    host with its own database and on a Docker install, from a terminal and from a
    pipe: no handler and no SDK capability is reached, and nothing is handed to the
    container that would run there with more authority than the caller has.

    Two repairs satisfy this and the choice is the owner's (decision 22): ask the
    gate before the proxy (then nothing is handed to docker and the refusal is
    printed here), or forward the role into the container (then docker is called,
    with the caller's role, and the CLI in there refuses)."""
    if docker_install:
        host.marker.write_text('marker')
    result = host.run(row.argv, role=role, tty=terminal)

    assert host.handlers == [], f'reached {host.handlers}'
    assert host.sdk.acted == [], f'reached the SDK: {host.sdk.names}'
    for exec_argv, client_role in host.execs:
        assert _role_in_container(exec_argv, client_role) == role, (
            f'`mmr {" ".join(row.argv)}` was handed to the container, where it runs as '
            f'{_role_in_container(exec_argv, client_role)!r}: {exec_argv}')
    if not host.execs:
        assert 'Refused by role policy' in result.text and role in result.text
        assert result.returncode == 1


def test_the_gate_was_really_asked_about_the_named_cells():
    """The parametrisation above is built from the gate's own answers; an empty or
    thinned one would pass vacuously. These are the cells the role documentation
    names, on both spellings of a command."""
    refused = {(role, row.label) for role, row in REFUSED}
    assert {('proposer', 'approve'), ('proposer', 'buy'), ('proposer', 'sell'), ('proposer', 'resize-positions'),
            ('proposer', 'strategies enable'), ('proposer', 'strat enable'), ('proposer', 'options buy'),
            ('approver', 'propose'), ('approver', 'buy'), ('approver', 'strategies reload'),
            ('intern', 'proposals'), ('intern', 'approve'), ('intern', 'portfolio'), ('intern', 'status'),
            } <= refused
    every_row = {row.label for row in cli_rows() if row.command not in _NO_CAPABILITY}
    assert {label for role, label in refused if role == 'intern'} == every_row       # an unknown role: everything
    assert len(every_row) > 200


@pytest.mark.parametrize('role', ROLES)
@pytest.mark.parametrize('row', [row for row in cli_rows() if row.command in _NO_CAPABILITY],
                         ids=lambda row: row.label)
def test_help_and_exit_carry_no_capability(host, role, row):
    """The rows left out above: dispatch answers them before the gate. That is only
    harmless because they reach nothing."""
    host.marker.write_text('marker')
    host.run(row.argv, role=role)
    assert host.handlers == [] and host.sdk.acted == [] and host.execs == []


# --------------------------------------------------------------------------- BUG-74 by name

@BUG_74
@pytest.mark.parametrize('role,argv', [
    ('proposer', ['approve', '3']),
    ('proposer', ['approve', '--all']),
    ('proposer', ['strategies', 'enable', 'orb_googl']),
    ('proposer', ['--json', 'approve', '3']),
    ('approver', ['propose', 'BHP', 'BUY', '--limit', '41.5', '--quantity', '300',
                  '--exchange', 'ASX', '--currency', 'AUD']),
    ('intern', ['proposals']),
], ids=lambda value: ' '.join(value) if isinstance(value, list) else value)
@pytest.mark.parametrize('terminal', [False, True], ids=['pipe', 'terminal'])
def test_the_reproduced_bypasses(host, role, argv, terminal):
    """The commands the defect was reproduced with, by name (the full argv a person
    types, where the walk above uses the shortest one the parser accepts)."""
    host.marker.write_text('marker')
    host.run(argv, role=role, tty=terminal)
    assert [exec_argv for exec_argv, client_role in host.execs
            if _role_in_container(exec_argv, client_role) != role] == []


@pytest.mark.parametrize('role,argv', [
    ('proposer', ['approve', '3']),
    ('proposer', ['strategies', 'enable', 'orb_googl']),
    ('approver', ['propose', 'BHP', 'BUY', '--limit', '41.5', '--quantity', '300']),
    ('intern', ['proposals']),
], ids=lambda value: ' '.join(value) if isinstance(value, list) else value)
def test_the_same_commands_are_refused_where_the_database_is_the_hosts_own(host, role, argv):
    """The control for the test above: with no container between the shell and its
    database the gate is reached, and it refuses."""
    result = host.run(argv, role=role)
    assert 'Refused by role policy' in result.text and result.returncode == 1
    assert host.execs == [] and host.handlers == [] and host.sdk.acted == []


def test_a_refusal_in_json_mode_is_one_document_that_says_so(host):
    import json
    result = host.run(['--json', 'buy', 'BHP', '--market', '--quantity', '300'], role='proposer')
    document = json.loads(result.stdout)
    assert document['success'] is False and document['error'] is True
    assert 'proposer' in document['message'] and result.returncode == 1
    assert host.sdk.acted == []


def _calls(function) -> list:
    tree = ast.parse(textwrap.dedent(inspect.getsource(function)))
    found = [(node.lineno, node.col_offset, ast.unparse(node.func))
             for node in ast.walk(tree) if isinstance(node, ast.Call)]
    return [name for _, _, name in sorted(found)]


def _asked_before(function, gate: str, *later: str) -> bool:
    names = _calls(function)
    return gate in names and all(names.index(gate) < names.index(name) for name in later if name in names)


@BUG_74
def test_the_gate_stands_before_the_proxy_or_the_role_travels_with_the_command():
    """The static shadow of the property above (which is the behaviour, and the one
    to trust): either the gate is asked before anything is handed to docker, or
    both docker argv - the terminal's and the pipe's - carry the role."""
    gate_first = (_asked_before(cli.main, '_role_allows', '_maybe_proxy_to_container')
                  or _asked_before(cli._maybe_proxy_to_container, '_role_allows', 'os.execvp', '_run_proxied'))
    role_travels = all("'-e'" in inspect.getsource(function) and 'MMR_' in inspect.getsource(function)
                       for function in (cli._maybe_proxy_to_container, cli._run_proxied))
    assert gate_first or role_travels


# --------------------------------------------------------------------------- what the proxy does today

def test_the_proxied_set_is_todays():
    """Which commands leave the host for the container is a security-relevant table:
    a member is judged by the container's gate (today: none), a non-member by the
    host's. Pinned by name so that neither direction can change unnoticed -
    `approve` dropping out (it would read the host's empty database) or `buy` /
    `sell` / `resize-positions` / `options` joining (they would leave the one gate
    that still refuses them)."""
    assert cli._DB_BACKED_COMMANDS == PROXIED_TODAY
    assert PROXIED_TODAY <= {row.command for row in cli_rows()}
    for still_on_the_host in ('buy', 'sell', 'resize-positions', 'resize', 'options', 'opt', 'close',
                              'close-all-positions', 'cancel', 'cancel-all', 'protect', 'to-market',
                              'reservations', 'restore-ack', 'risk', 'filter'):
        assert still_on_the_host not in cli._DB_BACKED_COMMANDS


@pytest.mark.parametrize('argv', [
    ['approve', '3'],
    ['approve', '--all', '--approver-key', 'k'],
    ['propose', 'BHP', 'BUY', '--limit', '41.5', '--quantity', '300', '--exchange', 'ASX', '--currency', 'AUD'],
    ['reject', '3', '--reason', 'changed thesis'],
    ['strategies', 'enable', 'orb_googl'],
    ['strat', 'reload'],
    ['--json', 'proposals'],
], ids=lambda argv: ' '.join(argv[:3]))
@pytest.mark.parametrize('terminal', [False, True], ids=['pipe', 'terminal'])
def test_an_operators_db_backed_command_is_handed_to_the_container_unchanged(host, argv, terminal):
    """The default role on a Docker install: the command runs where the live database
    is, with exactly the argv that was typed, as the service user, and the host
    process does nothing with it itself."""
    host.marker.write_text('marker')
    host.in_container_status = 3
    result = host.run(argv, tty=terminal)
    (exec_argv, _), = host.execs
    assert exec_argv[:2] == [DOCKER, 'exec']
    assert _command_handed_over(exec_argv) == argv
    options = exec_argv[2:exec_argv.index(CONTAINER)]
    assert options[options.index('-u') + 1] == 'trader'
    assert ('-t' in options) is terminal
    assert host.handlers == [] and host.sdk.calls == []
    if not terminal:
        assert result.returncode == 3                    # the in-container status is the command's status


@pytest.mark.parametrize('argv', [
    ['buy', 'BHP', '--market', '--quantity', '300'],
    ['sell', 'BHP', '--limit', '44', '--quantity', '300'],
    ['cancel', '12'],
    ['cancel-all'],
], ids=lambda argv: argv[0])
def test_an_order_command_stays_on_the_host(host, argv):
    """RPC-only commands never go to the container: the ports are mapped to the host."""
    host.marker.write_text('marker')
    host.run(argv)
    assert host.execs == [] and host.sdk.acted != []


@pytest.mark.parametrize('role,argv', [
    (None, ['approve', '3']), (None, ['propose', 'BHP', 'BUY', '--market', '--quantity', '300']),
    ('proposer', ['proposals']), ('proposer', ['propose', 'BHP', 'BUY', '--market', '--quantity', '300']),
    ('proposer', ['session']),
    ('approver', ['proposals']), ('approver', ['approve', '3']), ('approver', ['session']),
], ids=lambda value: value[0] if isinstance(value, list) else str(value))
@pytest.mark.parametrize('terminal', [False, True], ids=['pipe', 'terminal'])
def test_the_proxy_never_gives_the_command_a_role_the_shell_does_not_have(host, role, terminal, argv):
    """Commands each role IS allowed, which therefore go to the container: whatever the
    proxy forwards, it must not state a role of its own. A docker argv that names
    `operator` for a proposer's shell would be the bypass written down."""
    host.marker.write_text('marker')
    host.run(argv, role=role, tty=terminal)
    assert host.execs
    for exec_argv, _ in host.execs:
        stated = [part.split('=', 1)[1].strip().lower() for part in exec_argv[:exec_argv.index(CONTAINER)]
                  if part.startswith('MMR_ROLE=')]
        assert all(value == (role or 'operator') for value in stated), f'the proxy states {stated} for {role!r}'


@pytest.mark.parametrize('terminal', [False, True], ids=['pipe', 'terminal'])
def test_the_approver_key_is_never_written_into_an_argv(host, terminal):
    """An argv is readable by every process on the machine. Today the proxy drops an
    environment MMR_APPROVER_KEY altogether (an approval above the tier then fails
    closed); whatever it forwards one day, the VALUE must not be in the command line."""
    host.marker.write_text('marker')
    host.run(['approve', '3'], tty=terminal, MMR_APPROVER_KEY='s3cr3t-out-of-band')
    assert host.execs
    for argv in [exec_argv for exec_argv, _ in host.execs] + host.docker_calls:
        assert not any('s3cr3t-out-of-band' in part for part in argv)


@pytest.mark.parametrize('opt_out', ['MMR_NO_CONTAINER_PROXY', 'MMR_ALLOW_HOST_DB'])
def test_either_opt_out_keeps_the_command_on_the_host(host, opt_out):
    host.marker.write_text('marker')
    host.run(['proposals'], **{opt_out: '1'})
    assert host.execs == [] and host.handlers == ['_handle_proposals']


def test_inside_the_container_nothing_is_proxied(host, monkeypatch):
    host.marker.write_text('marker')
    monkeypatch.setattr(os.path, 'exists', lambda path, _real=os.path.exists: True if path == '/.dockerenv' else _real(path))
    host.run(['proposals'])
    assert host.execs == [] and host.handlers == ['_handle_proposals']
