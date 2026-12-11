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

Standard library only: ``tests/conftest.py`` installs this before the first
``trader`` import.
"""
import os
import stat
import tempfile
from typing import List

RUNTIMES = ('docker', 'podman')
STUB_EXIT = 97
STUB_DIR_ENV = 'MMR_PYTEST_CONTAINER_STUBS'
CALLS_FILE = 'calls.log'

_STUB = '''#!/bin/sh
# Installed by tests/container_runtime_guard.py: tests may not start a container runtime.
printf '%s %s\\n' "{name}" "$*" >> "{log}"
echo "tests may not run {name}: refused by tests/container_runtime_guard.py" >&2
exit {code}
'''


def write_stubs(directory: str) -> str:
    """Write a refusing ``docker`` and ``podman`` into ``directory``; return the path of
    the file they record their calls in."""
    log = os.path.join(directory, CALLS_FILE)
    for name in RUNTIMES:
        path = os.path.join(directory, name)
        with open(path, 'w') as handle:
            handle.write(_STUB.format(name=name, log=log, code=STUB_EXIT))
        os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return log


def install() -> str:
    """Put the stubs first on ``PATH`` and set the proxy's opt-out. Idempotent: a process
    that already carries a stub directory (a pytest started by a test) keeps it, so the
    calls of a whole process tree are recorded in one place."""
    directory = os.environ.get(STUB_DIR_ENV, '')
    if not (directory and os.path.isdir(directory)):
        directory = tempfile.mkdtemp(prefix='mmr-pytest-no-container-')
        os.environ[STUB_DIR_ENV] = directory
    write_stubs(directory)
    entries = [entry for entry in os.environ.get('PATH', '').split(os.pathsep) if entry != directory]
    os.environ['PATH'] = os.pathsep.join([directory, *entries])
    os.environ.setdefault('MMR_NO_CONTAINER_PROXY', '1')
    return directory


def stub_directory() -> str:
    return os.environ.get(STUB_DIR_ENV, '')


def recorded_calls(directory: str = '') -> List[str]:
    """Every command line a stub in ``directory`` (default: this session's) was run with."""
    log = os.path.join(directory or stub_directory(), CALLS_FILE)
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
