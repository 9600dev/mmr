"""No test starts a container runtime, whatever the code under test does.

On a Docker install the host CLI re-executes every DuckDB-backed command inside
the running container (``mmr_cli._maybe_proxy_to_container``), and the mmr-skill
helpers run ``docker exec`` by name. Until 2026-12-11 the only thing between a
test that drives ``cli.main()`` and the live container was a variable that
PRODUCTION code reads (``MMR_NO_CONTAINER_PROXY``). A mutation run edited that
line and ran the CLI tests: 220 commands were executed in the live paper
container as operator. A strategy was switched on, ``position_sizing.yaml`` was
reset, proposals were created, a backtest run was deleted, and ``approve`` ran
six times against an id that happened to be a dead proposal.

A guard that lives in the code under test is removed by the edit it is supposed
to survive. This one does not depend on that code:

1. ``docker`` and ``podman`` resolve, for this process and every child it
   starts, to stubs that record their arguments and exit ``STUB_EXIT`` (97).
   Whatever a mutant, a refactoring or a helper decides to run, it runs a stub.
2. The proxy's own opt-out is set for the session as well, so the ordinary case
   never gets as far as the stub.
3. A session in which a stub WAS called fails (``tests/conftest.py``,
   ``pytest_sessionfinish``): a test that reaches the container runtime is a
   hole even though nothing real started.

A test that needs a container runtime on purpose puts its own fake FIRST on
``PATH`` (``tests/test_cli_container_proxy_signals.py``) or stubs
``shutil.which`` / ``subprocess`` (``tests/test_cli_container_proxy.py``);
neither reaches these stubs.

The stubs live in ONE directory per user and are never removed: a session that
made its own directory left one behind per run (2,664 in five hours of agent
runs on 2026-12-11), and removing it at exit would hand a child that outlives
its session the real ``docker`` again. What is per session is the file the
stubs record in, named by ``MMR_PYTEST_CONTAINER_CALLS``; it does not exist
unless a stub was called.

Standard library only: ``tests/conftest.py`` installs this before the first
``trader`` import.
"""
import os
import stat
import tempfile
import uuid
from typing import List

RUNTIMES = ('docker', 'podman')
STUB_EXIT = 97
STUB_DIR_ENV = 'MMR_PYTEST_CONTAINER_STUBS'
CALLS_ENV = 'MMR_PYTEST_CONTAINER_CALLS'
CALLS_FILE = 'calls.log'

_STUB = '''#!/bin/sh
# Installed by tests/container_runtime_guard.py: tests may not start a container runtime.
printf '%s %s\\n' "{name}" "$*" >> {log}
echo "tests may not run {name}: refused by tests/container_runtime_guard.py" >&2
exit {code}
'''


def _write_stub(path: str, text: str) -> None:
    """Replace ``path`` by ``text`` in one step (sessions share the directory), and only
    when it differs."""
    try:
        with open(path) as handle:
            if handle.read() == text and os.access(path, os.X_OK):
                return
    except OSError:
        pass
    scratch = f'{path}.{os.getpid()}.{uuid.uuid4().hex[:8]}'
    with open(scratch, 'w') as handle:
        handle.write(text)
    os.chmod(scratch, 0o755)
    os.replace(scratch, path)


def write_stubs(directory: str) -> str:
    """Write a refusing ``docker`` and ``podman`` into ``directory`` that record in
    ``<directory>/calls.log`` whatever the environment says; return that path. For a
    test that wants a private pair."""
    log = os.path.join(directory, CALLS_FILE)
    for name in RUNTIMES:
        _write_stub(os.path.join(directory, name),
                    _STUB.format(name=name, log=f'"{log}"', code=STUB_EXIT))
    return log


def session_stub(name: str, directory: str) -> str:
    """The text of a session's stub: it records in the file ``MMR_PYTEST_CONTAINER_CALLS``
    names, and in ``<directory>/calls.log`` when a child has lost that variable - a call
    is recorded either way."""
    fallback = os.path.join(directory, CALLS_FILE)
    return _STUB.format(name=name, log=f'"${{{CALLS_ENV}:-{fallback}}}"', code=STUB_EXIT)


def _shared_directory() -> str:
    """The one stub directory of this user: ours, a real directory, closed to others.
    Anything else in its place is not used (a fresh private directory is)."""
    directory = os.path.join(tempfile.gettempdir(), f'mmr-pytest-no-container-{os.getuid()}')
    try:
        os.mkdir(directory, 0o700)
    except FileExistsError:
        pass
    info = os.lstat(directory)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
        return tempfile.mkdtemp(prefix='mmr-pytest-no-container-')
    return directory


def install() -> str:
    """Put the stubs first on ``PATH``, name this session's record and set the proxy's
    opt-out. Idempotent: a process that already carries a stub directory and a record
    (a pytest started by a test) keeps both, so the calls of a whole process tree are
    recorded in one place."""
    directory = os.environ.get(STUB_DIR_ENV, '')
    if not (directory and os.path.isdir(directory)):
        directory = _shared_directory()
        os.environ[STUB_DIR_ENV] = directory
    for name in RUNTIMES:
        _write_stub(os.path.join(directory, name), session_stub(name, directory))
    if not os.environ.get(CALLS_ENV):
        os.environ[CALLS_ENV] = os.path.join(directory, f'calls-{os.getpid()}-{uuid.uuid4().hex[:8]}.log')
    entries = [entry for entry in os.environ.get('PATH', '').split(os.pathsep) if entry != directory]
    os.environ['PATH'] = os.pathsep.join([directory, *entries])
    os.environ.setdefault('MMR_NO_CONTAINER_PROXY', '1')
    return directory


def stub_directory() -> str:
    return os.environ.get(STUB_DIR_ENV, '')


def recorded_calls(directory: str = '') -> List[str]:
    """Every command line a stub was run with: this session's record, or - given a
    directory - the record of the private stubs ``write_stubs`` put there."""
    log = os.path.join(directory, CALLS_FILE) if directory else os.environ.get(CALLS_ENV, '')
    if not log:
        return []
    try:
        with open(log) as handle:
            return [line.rstrip('\n') for line in handle if line.strip()]
    except FileNotFoundError:
        return []


def failure_report(calls: List[str]) -> str:
    """What the session says when a test reached a container runtime."""
    shown = '\n'.join(f'    {line}' for line in calls[:20])
    more = f'\n    ... and {len(calls) - 20} more' if len(calls) > 20 else ''
    return (
        f'{len(calls)} container-runtime command(s) were started by this test run and '
        f'refused by the stubs of tests/container_runtime_guard.py:\n{shown}{more}\n'
        'A test (or the code it drives) tried to run docker / podman. On a host with the '
        'stack up that is a command in the LIVE container. Find the test and keep it away '
        'from the container runtime; do not remove the stub.'
    )
