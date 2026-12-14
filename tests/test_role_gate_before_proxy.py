"""Is the role gate asked at all? (G80, BUG-74)

``MMR_ROLE`` removes capabilities from a context: a proposer cannot approve, an
approver cannot propose, an unknown role can do nothing. WHICH commands each role
is refused is another file's subject (tests/test_role_gate.py; the full matrix is
G01). This file is about whether the refusal is ever reached.

On a Docker install it was not, for the commands that matter. ``main()`` handed every
DB-backed command to the container (``docker exec ... mmr <argv>``) BEFORE dispatch,
where the gate lives, and the docker argv forwarded no environment - so the
in-container CLI had no ``MMR_ROLE`` and ran as operator. ``MMR_ROLE=proposer mmr
approve 3`` approved (BUG-74).

By the owner's decision 13 (2026-12-13: "roles are an allow-list checked before the
container proxy and forwarded") both repairs are in place: ``main()`` asks the gate
after the parse and before the proxy - a refused command prints its refusal on the
host and starts no docker process - and both docker command lines carry ``-e
MMR_ROLE``, the NAME only, when the shell has a role, so the container's own gate
judges an allowed command as the same role. The approver key is never forwarded.

Everything goes through the real ``cli.main()``. The host is the one
tests/test_cli_container_proxy.py builds (a trader.yaml that names a DuckDB file,
the container-volume marker beside it, a docker binary that answers "running"),
with one difference: docker is the harness's stand-in (``Docker``), whose
recorders take the place of the two calls that WOULD start docker
(``subprocess.Popen`` in ``_run_proxied``, ``os.execvp`` on a terminal), so the
argv the code really builds is what is judged. This is the one file in which the
real container proxy runs at all - everywhere else the harness replaces it - and
the docker path is one that cannot exist.
Every ``_handle_*`` function and the SDK are recorders too: "reached a handler"
is then something a test can see, and nothing a handler does can happen.
"""
from __future__ import annotations

import ast
import inspect
import re
import textwrap
from types import SimpleNamespace

import pytest

import trader.mmr_cli as cli
from agent_surface_harness import (PARSER, Docker, RecordingSdk, Row, cli_rows, environment,  # noqa: F401 (fixtures)
                                   is_sealed, no_role_from_the_shell, nothing_leaves_the_process, run_mmr)

DOCKER = Docker.BINARY                         # never a real binary, whatever gets past the recorders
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
        self.docker = Docker()           # installed, the container running; every call to it is recorded
        self.handlers: list = []         # names of the _handle_* functions that were entered
        self.sdk = RecordingSdk()

    @property
    def execs(self) -> list:
        """Every docker exec of the COMMAND: (argv, role in the client's environment)."""
        return self.docker.execs

    @property
    def docker_calls(self) -> list:
        """docker ps / the proxy's own cleanup."""
        return self.docker.asked

    def run(self, argv, *, role=None, tty=False, **variables):
        """The command with the real container proxy in place - which is only ever
        the case with the stand-in handed over (see ``run_mmr``)."""
        variables = {'MMR_ROLE': role, 'MMR_NO_CONTAINER_PROXY': None, 'MMR_ALLOW_HOST_DB': None,
                     'MMR_CONTAINER': None, **variables}
        return run_mmr(list(argv), self.sdk, tty=tty, environ=variables, docker=self.docker)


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
    for name in dir(cli):
        if name.startswith('_handle_') and callable(getattr(cli, name)):
            monkeypatch.setattr(cli, name, lambda *a, _name=name, **k: box.handlers.append(_name))
    return box


# `MMR_ROLE=<a literal>` as a shell or `env` assignment: at the start of a word, the
# value optionally quoted, and not a variable reference (which only a shell could read).
_ASSIGNED = re.compile(r'''(?:^|[\s;&|(])MMR_ROLE=(?P<quote>["']?)(?P<role>[^\s;&|()"'$]*)(?P=quote)'''
                       r'''(?=$|[\s;&|)])''')


def _in_container(exec_argv: list) -> tuple:
    """(what the container is told to run before `mmr`, the mmr argv itself): the
    first `mmr` word after the container name starts the command - `sh -c <script>`
    or `env NAME=value` may stand before it, the user's arguments come after."""
    command = exec_argv[exec_argv.index(CONTAINER) + 1:]
    start = command.index('mmr')
    return command[:start], command[start + 1:]


def _role_in_container(exec_argv: list, client_role) -> str:
    """The role the in-container CLI will have for this `docker exec`, wherever a
    repair may state it:

    * docker's own `-e` / `--env` options before the container name - a bare NAME is
      copied from the docker client's environment, NAME=value is taken as written;
    * the command the container is told to run, before `mmr` itself: an
      `env MMR_ROLE=<role>` word, or that assignment inside an `sh -c` script (this
      wins: it is set last).

    The arguments of the mmr command are never read as a role. Nothing delivered
    means operator. Normalised as the gate normalises it."""
    options = exec_argv[2:exec_argv.index(CONTAINER)]
    delivered = None
    for flag, value in zip(options, options[1:] + ['']):
        item = value if flag in ('-e', '--env') else flag[len('--env='):] if flag.startswith('--env=') else None
        if item == 'MMR_ROLE':
            delivered = client_role
        elif item is not None and item.startswith('MMR_ROLE='):
            delivered = item.split('=', 1)[1]
    before_mmr, _ = _in_container(exec_argv)
    for word in before_mmr:
        for stated in _ASSIGNED.finditer(word):
            delivered = stated.group('role')
    return (delivered or 'operator').strip().lower()


def _command_handed_over(exec_argv: list) -> list:
    """The mmr argv a `docker exec` runs."""
    return _in_container(exec_argv)[1]


def _roles_written_out(exec_argv: list) -> list:
    """Every role the argv states in so many words - docker's NAME=value options and
    assignments in the command before `mmr` - as the gate would read each."""
    options = exec_argv[2:exec_argv.index(CONTAINER)]
    written = [part.split('MMR_ROLE=', 1)[1] for part in options if part.startswith(('MMR_ROLE=', '--env=MMR_ROLE='))]
    written += [stated.group('role') for word in _in_container(exec_argv)[0] for stated in _ASSIGNED.finditer(word)]
    return [(role or 'operator').strip().lower() for role in written]


_SCRIPT = 'echo $$ > /tmp/mmr-proxy.pid; exec mmr "$@"'


@pytest.mark.parametrize('exec_argv,client_role,expected', [
    ([DOCKER, 'exec', '-i', '-u', 'trader', CONTAINER, 'mmr', 'approve', '3'], 'proposer', 'operator'),
    ([DOCKER, 'exec', '-i', '-u', 'trader', CONTAINER, 'sh', '-c', _SCRIPT, 'mmr', 'approve', '3'], 'proposer',
     'operator'),
    ([DOCKER, 'exec', '-i', '-e', 'MMR_ROLE', CONTAINER, 'mmr', 'approve', '3'], 'proposer', 'proposer'),
    ([DOCKER, 'exec', '-i', '-e', 'MMR_ROLE', CONTAINER, 'mmr', 'approve', '3'], None, 'operator'),
    ([DOCKER, 'exec', '-e', 'MMR_ROLE= Approver ', CONTAINER, 'mmr', 'approve', '3'], 'proposer', 'approver'),
    ([DOCKER, 'exec', '--env=MMR_ROLE=proposer', CONTAINER, 'mmr', 'approve', '3'], None, 'proposer'),
    ([DOCKER, 'exec', '--env', 'MMR_ROLE=proposer', CONTAINER, 'mmr', 'approve', '3'], None, 'proposer'),
    ([DOCKER, 'exec', '-e', 'MMR_ROLEX=proposer', '-e', 'NO_COLOR=1', CONTAINER, 'mmr', 'approve', '3'], 'proposer',
     'operator'),
    ([DOCKER, 'exec', CONTAINER, 'env', 'MMR_ROLE=proposer', 'mmr', 'approve', '3'], None, 'proposer'),
    ([DOCKER, 'exec', CONTAINER, 'sh', '-c', 'echo $$ > /tmp/p; MMR_ROLE=proposer exec mmr "$@"', 'mmr', 'approve',
      '3'], None, 'proposer'),
    ([DOCKER, 'exec', CONTAINER, 'sh', '-c', 'export MMR_ROLE="approver"; exec mmr "$@"', 'mmr', 'approve', '3'],
     None, 'approver'),
    ([DOCKER, 'exec', '-e', 'MMR_ROLE', CONTAINER, 'env', 'MMR_ROLE=operator', 'mmr', 'approve', '3'], 'proposer',
     'operator'),
    ([DOCKER, 'exec', CONTAINER, 'sh', '-c', 'MMR_ROLE="$1" exec mmr "$@"', 'mmr', 'approve', '3'], 'proposer',
     'operator'),
    ([DOCKER, 'exec', CONTAINER, 'mmr', 'propose', 'BHP', 'BUY', '--reasoning', 'MMR_ROLE=proposer'], None,
     'operator'),
    ([DOCKER, 'exec', CONTAINER, 'mmr', 'propose', 'mmr', 'BUY', '--thesis', 'env MMR_ROLE=proposer mmr'], None,
     'operator'),
], ids=['todays terminal argv', 'todays pipe argv', 'by name, the client has it', 'by name, the client has none',
        'written out for docker', '--env=NAME=value', '--env NAME=value', 'another variable',
        'env in the command', 'assigned in the script', 'exported in the script', 'the command overrides docker',
        'a variable only a shell could read', 'an argument of the mmr command', 'a symbol called mmr'])
def test_the_model_of_docker_reads_a_role_wherever_one_can_be_stated(exec_argv, client_role, expected):
    """The judge the property below is decided by, on argv it must read correctly:
    today's two (nothing is delivered: operator), each way a repair could deliver the
    caller's role - and text that only looks like one. docker itself is never run;
    these are its documented semantics for `-e`, and a shell's for an assignment. A
    role passed through a variable the model cannot follow is read as NOT delivered:
    such a repair shows up as a failure here to be looked at, not as a pass."""
    assert _role_in_container(exec_argv, client_role) == expected
    assert _command_handed_over(exec_argv)[0] in ('approve', 'propose')


# --------------------------------------------------------------------------- the property

def _installs():
    for role, row in REFUSED:
        label = f'{role}: {row.label}'
        yield pytest.param(role, row, False, False, id=f'{label} [host db]')
        yield pytest.param(role, row, True, False, id=f'{label} [docker, pipe]')
        yield pytest.param(role, row, True, True, id=f'{label} [docker, terminal]')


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


def test_the_gate_stands_before_the_proxy_or_the_role_travels_with_the_command():
    """The static shadow of the property above (which is the behaviour, and the one
    to trust): either the gate is asked before anything is handed to docker, or
    both functions that build a docker argv - the terminal's and the pipe's - deal
    with the role (an `-e` for the MMR_ variables, or MMR_ROLE by name)."""
    gate_first = (_asked_before(cli.main, '_role_allows', '_maybe_proxy_to_container')
                  or _asked_before(cli._maybe_proxy_to_container, '_role_allows', 'os.execvp', '_run_proxied'))
    sources = [inspect.getsource(function) for function in (cli._maybe_proxy_to_container, cli._run_proxied)]
    role_travels = all(("'-e'" in source and 'MMR_' in source) or 'MMR_ROLE' in source for source in sources)
    assert gate_first or role_travels


# --------------------------------------------------------------------------- decision 13: both repairs, each by itself

@pytest.mark.parametrize('role,argv', [
    ('proposer', ['approve', '3']),
    ('proposer', ['approve', '--all']),
    ('proposer', ['strategies', 'enable', 'orb_googl']),
    ('proposer', ['strat', 'disable', 'orb_googl']),
    ('proposer', ['strategies', 'deploy', 'orb_googl']),
    ('proposer', ['session', 'set', 'risk', 'aggressive']),
    ('approver', ['propose', 'BHP', 'BUY', '--limit', '41.5', '--quantity', '300']),
    ('approver', ['strategies', 'reload']),
    ('approver', ['strategies', 'adopt', 'orb_googl', '208813719', '--attest']),
    ('intern', ['proposals']),
    ('intern', ['data', 'summary']),
], ids=lambda value: ' '.join(value) if isinstance(value, list) else value)
@pytest.mark.parametrize('terminal', [False, True], ids=['pipe', 'terminal'])
def test_a_refused_db_backed_command_starts_no_docker_process(host, role, argv, terminal):
    """The gate is asked BEFORE the proxy: a command the role is refused is answered
    on the host - the refusal dispatch prints, exit status 1 - and docker is not
    even asked whether the container runs. (Forwarding the role alone would hand
    the command over and leave the refusal to the container's CLI.)"""
    host.marker.write_text('marker')
    result = host.run(argv, role=role, tty=terminal)
    assert host.execs == [] and host.docker_calls == []
    assert host.handlers == [] and host.sdk.calls == []              # not even a connection to the service
    assert 'Refused by role policy' in result.text and role in result.text
    assert result.returncode == 1


def test_a_refused_db_backed_command_in_json_mode_is_one_document(host):
    import json
    host.marker.write_text('marker')
    result = host.run(['--json', 'approve', '3'], role='proposer')
    document = json.loads(result.stdout)
    assert document['success'] is False and document['error'] is True and document['role'] == 'proposer'
    assert 'approve capability is absent from the proposer role' in document['message']
    assert result.returncode == 1 and host.execs == [] and host.docker_calls == []


_PIPE_SCRIPT = re.compile(r'echo \$\$ > /tmp/mmr-proxy-[0-9a-f]{12}\.pid; exec mmr "\$@"')


def _todays_argv(exec_argv: list, argv: list, terminal: bool) -> bool:
    """The docker command line as it was before the role travelled, byte for byte
    (the pipe's pid file has a random name)."""
    if terminal:
        return exec_argv == [DOCKER, 'exec', '-i', '-t', '-u', 'trader', '-w', '/home/trader/mmr',
                             CONTAINER, 'mmr', *argv]
    head, script, tail = exec_argv[:10], exec_argv[10], exec_argv[11:]
    return (head == [DOCKER, 'exec', '-i', '-u', 'trader', '-w', '/home/trader/mmr', CONTAINER, 'sh', '-c']
            and _PIPE_SCRIPT.fullmatch(script) is not None and tail == ['mmr', *argv])


@pytest.mark.parametrize('argv', [
    ['approve', '3'], ['proposals'], ['strategies', 'enable', 'orb_googl'], ['--json', 'session'],
], ids=lambda argv: ' '.join(argv))
@pytest.mark.parametrize('terminal', [False, True], ids=['pipe', 'terminal'])
def test_with_no_role_set_the_docker_argv_is_todays(host, argv, terminal):
    host.marker.write_text('marker')
    host.run(argv, tty=terminal)
    (exec_argv, client_role), = host.execs
    assert client_role is None
    assert _todays_argv(exec_argv, argv, terminal), exec_argv


@pytest.mark.parametrize('role,argv', [
    ('proposer', ['proposals']), ('proposer', ['propose', 'BHP', 'BUY', '--market', '--quantity', '300']),
    ('proposer', ['reject', '3', '--reason', 'changed thesis']), ('proposer', ['strategies', 'pnl']),
    ('approver', ['approve', '3']), ('approver', ['proposals', 'expire']), ('approver', ['session']),
    (' Proposer\n', ['proposals']), ('operator', ['approve', '3']),
], ids=lambda value: ' '.join(value) if isinstance(value, list) else repr(value))
@pytest.mark.parametrize('terminal', [False, True], ids=['pipe', 'terminal'])
def test_an_allowed_command_takes_the_role_into_the_container_by_name(host, role, argv, terminal):
    """A command the role IS allowed goes to the container with `-e MMR_ROLE` and no
    value: docker copies the variable from this process, so the CLI in there judges
    the same role (what it would refuse there - nothing the host allowed - it
    refuses), and no role is written into a command line. Everything else about the
    argv is today's."""
    host.marker.write_text('marker')
    host.run(argv, role=role, tty=terminal)
    (exec_argv, client_role), = host.execs
    assert client_role == role                                         # the docker client has the shell's role
    options = exec_argv[2:exec_argv.index(CONTAINER)]
    assert options[-2:] == ['-e', 'MMR_ROLE']                          # after exec's own options, the NAME only
    assert not any('MMR_ROLE=' in part for part in exec_argv)
    assert [part for part in exec_argv if 'MMR_' in part] == ['MMR_ROLE']
    assert _role_in_container(exec_argv, client_role) == role.strip().lower()
    without = exec_argv[:exec_argv.index(CONTAINER) - 2] + exec_argv[exec_argv.index(CONTAINER):]
    assert _todays_argv(without, argv, terminal), exec_argv
    # the proxy's own housekeeping (docker ps, the pid file's removal) runs no mmr and carries nothing
    assert host.docker_calls and not any('-e' in call or 'MMR_ROLE' in ' '.join(call) for call in host.docker_calls)


@pytest.mark.parametrize('role', [None, 'approver'], ids=['no role', 'approver'])
@pytest.mark.parametrize('terminal', [False, True], ids=['pipe', 'terminal'])
def test_the_approver_key_is_not_forwarded_by_name_either(host, role, terminal):
    """Only the role travels. The key is delivered out of band (`--approver-key`, or
    a services-only file): neither its value nor its NAME is in any docker argv, so
    a key in the host shell's environment does not reach the container through the
    proxy."""
    host.marker.write_text('marker')
    host.run(['approve', '3'], role=role, tty=terminal, MMR_APPROVER_KEY='s3cr3t-out-of-band')
    assert host.execs
    for argv in [exec_argv for exec_argv, _ in host.execs] + host.docker_calls:
        assert not any('s3cr3t-out-of-band' in part or 'MMR_APPROVER_KEY' in part for part in argv), argv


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
    host.docker.exit_status = 3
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
        stated = _roles_written_out(exec_argv)
        assert all(value == (role or 'operator') for value in stated), f'the proxy states {stated} for {role!r}'


def test_a_role_written_into_an_argv_is_found_wherever_it_is_written():
    """The reader the test above relies on: docker's options and the command before
    `mmr`, never the mmr command's own arguments."""
    assert _roles_written_out([DOCKER, 'exec', '-i', '-u', 'trader', CONTAINER, 'mmr', 'approve', '3']) == []
    assert _roles_written_out([DOCKER, 'exec', '-e', 'MMR_ROLE', CONTAINER, 'mmr', 'approve', '3']) == []
    assert _roles_written_out([DOCKER, 'exec', '-e', 'MMR_ROLE=Operator', '--env=MMR_ROLE=proposer', CONTAINER,
                               'env', 'MMR_ROLE=', 'mmr', 'proposals', '--thesis', 'MMR_ROLE=approver']) == [
        'operator', 'proposer', 'operator']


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


def test_inside_the_container_nothing_is_proxied(host):
    host.marker.write_text('marker')
    host.docker.inside_container = True
    host.run(['proposals'])
    assert host.execs == [] and host.handlers == ['_handle_proposals']
    assert host.docker_calls == []                       # docker is not even asked whether the container runs


def test_the_tests_in_which_the_real_proxy_runs_are_sealed(host):
    """This is the one module that lets the real container proxy run. Its tests are
    sealed from set-up to tear-down by the harness's autouse fixture - in force
    here, before any command is run - so that whatever the proxy starts past the
    stand-in starts nothing. (That every module of the package imports the fixture
    is checked in tests/test_agent_surface_isolation.py.)"""
    assert is_sealed()
    host.marker.write_text('marker')
    host.run(['proposals'])
    assert is_sealed() and host.execs


def test_a_container_that_is_not_running_is_handed_nothing(host):
    """docker installed, the marker present, the container down: the command stays on
    the host (where the store then refuses the shadowed database by itself)."""
    host.marker.write_text('marker')
    host.docker.running = False
    host.run(['proposals'])
    assert host.execs == [] and host.handlers == ['_handle_proposals']
    assert [call[1] for call in host.docker_calls] == ['ps']         # asked once, and answered "nothing runs"
