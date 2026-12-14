"""No test run reads or writes the operator's live configuration directory.

``~/.config/mmr`` holds the strategy roster, the sizing rules, the trading
filter and the risk limits of the running stack, and it is bind-mounted into
the container. Importing the trading code creates that directory when it is
missing, copies into it every bundled template it does not hold, and reads
``logging.yaml`` and ``trader.yaml`` there. Until 2026-12-15 a host pytest run
did all of that in the live directory, and the only thing between a test and a
write there was the test's own patching: ``tests/test_position_sizing_config_path.py``
saves a sizing file through the default path and was kept out of the live
``position_sizing.yaml`` by one replaced function that the sizing code happens
to look up at the moment of the call.

Two things, as for the container runtime (``tests/container_runtime_guard.py``):

1. The override. ``MMR_CONFIG_DIR`` names a scratch directory for this process
   and every child it starts, set before the first ``trader`` import. Production
   code honours the variable only under the suite's own switch ``MMR_PYTEST=1``
   (``trader.container.config_dir_in_force``); every default of that directory
   in the code is derived from it. The templates are copied into the scratch
   directory, as on a fresh machine.
2. The guard, which is what still holds when the override is lost to an edit
   (the lesson of 2026-12-11: a guard inside the code under test is removed by
   the edit it is supposed to survive). The names and modification times under
   the REAL directory - names and times only, no file is opened - are recorded
   when the session starts, and a session at whose end anything there appeared,
   changed or went away FAILS, naming the files (``tests/conftest.py``,
   ``pytest_sessionfinish``). A change the operator or the running stack made
   during the run trips it too; the report says so.

The real directory is fixed when the session starts, before any test moves
``HOME``, and handed to nested sessions in ``MMR_PYTEST_GUARDED_CONFIG_DIR`` so
a pytest started by a test with a scratch home still guards the real one.

Standard library only: ``tests/conftest.py`` installs this before the first
``trader`` import.
"""
import atexit
import os
import shutil
import tempfile
from typing import Dict, List

LIVE_CONFIG_DIR = '~/.config/mmr'
CONFIG_DIR_ENV = 'MMR_CONFIG_DIR'
GUARDED_ENV = 'MMR_PYTEST_GUARDED_CONFIG_DIR'

ROOT = '.'

# What this session watches: the directory, and what was under it at the start.
_WATCH: Dict[str, object] = {'directory': '', 'before': {}}


def snapshot(directory: str) -> Dict[str, int]:
    """Every name under ``directory`` -> its modification time in nanoseconds
    (``lstat``: a link is not followed and no file is opened). A directory is a
    name ending in ``/`` with no time of its own - its time moves with every
    entry made in it, which the names already say. ``{}`` when ``directory``
    does not exist; ``{'.': 0, ...}`` when it does."""
    if not os.path.isdir(directory):
        return {}
    seen: Dict[str, int] = {ROOT: 0}
    for folder, subfolders, files in os.walk(directory, followlinks=False):
        below = os.path.relpath(folder, directory)
        prefix = '' if below == os.curdir else below + os.sep
        for name in subfolders:
            seen[f'{prefix}{name}{os.sep}'] = 0
        for name in files:
            try:
                seen[f'{prefix}{name}'] = os.lstat(os.path.join(folder, name)).st_mtime_ns
            except OSError:
                seen[f'{prefix}{name}'] = -1          # there, and cannot be read: still a name
    return seen


def differences(before: Dict[str, int], after: Dict[str, int]) -> List[str]:
    """What is not as it was: ``appeared: <name>``, ``changed: <name>``,
    ``removed: <name>``, in name order."""
    found = []
    for name in sorted(set(before) | set(after)):
        if name not in before:
            found.append(f'appeared: {name}')
        elif name not in after:
            found.append(f'removed: {name}')
        elif before[name] != after[name]:
            found.append(f'changed: {name}')
    return found


def watch(directory: str) -> None:
    """Record what is under ``directory`` now; ``changes()`` compares with it."""
    _WATCH['directory'] = directory
    _WATCH['before'] = snapshot(directory)


def guarded_directory() -> str:
    return str(_WATCH['directory'])


def changes() -> List[str]:
    """What appeared, changed or went away under the watched directory since
    ``watch``. ``[]`` when nothing is watched."""
    directory = guarded_directory()
    if not directory:
        return []
    before = _WATCH['before']
    assert isinstance(before, dict)
    return differences(before, snapshot(directory))


def _remove_scratch(directory: str, owner: int) -> None:
    if os.getpid() == owner:                 # never a forked child's exit
        shutil.rmtree(directory, ignore_errors=True)


def install() -> str:
    """Name a scratch configuration directory for this process and its children,
    and start watching the real one. Returns the scratch directory.

    One scratch directory per session, as on a fresh machine: a copy left by an
    earlier run would answer for a template. It is removed when the session's
    process ends."""
    guarded = os.environ.get(GUARDED_ENV) or os.path.expanduser(LIVE_CONFIG_DIR)
    os.environ[GUARDED_ENV] = guarded
    scratch = tempfile.mkdtemp(prefix='mmr-pytest-config-')
    os.environ[CONFIG_DIR_ENV] = scratch
    atexit.register(_remove_scratch, scratch, os.getpid())
    watch(guarded)
    return scratch


def failure_report(found: List[str]) -> str:
    """What the session says when the live configuration directory is not as it
    was when the run started."""
    shown = '\n'.join(f'    {line}' for line in found[:20])
    more = f'\n    ... and {len(found) - 20} more' if len(found) > 20 else ''
    return (
        f'{len(found)} name(s) under the live configuration directory {guarded_directory()} '
        f'are not as they were when this test run started:\n{shown}{more}\n'
        'That directory holds the strategy roster, the sizing rules, the trading filter and '
        'the risk limits of the running stack. A test (or the code it drives) wrote there, or '
        'the operator or the stack changed it during the run. If it was a test: find it and '
        'keep it in the scratch directory MMR_CONFIG_DIR names; do not remove this guard.'
    )
