"""The temporary directories the test harness makes are gone when its process ends.

``tests/conftest.py`` names three directories of its own before any ``trader``
import - the vendor-list cache, the gateway-recovery directory, the place of
the private-values list - and made each with a bare ``mkdtemp``: three per
pytest PROCESS, never removed. A sharded run of the suite starts hundreds of
processes; 31,438 such directories stood in the temporary volume on
2026-12-21, on a machine where the rate of file events has twice been the
cause of trouble.
"""
from __future__ import annotations

import os
import subprocess
import sys

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

CHILD = '''
import os, sys
sys.path.insert(0, "tests")
import conftest
print(os.environ["MMR_CACHE_DIR"])
print(os.environ["MMR_GATEWAY_RECOVERY_DIR"])
print(os.path.dirname(os.environ["MMR_PRIVATE_VALUES_FILE"]))
'''


def _a_process_that_loads_the_harness():
    """Another interpreter imports conftest, says which directories it was
    given, and ends."""
    done = subprocess.run([sys.executable, '-c', CHILD], cwd=REPO, capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr[-2000:]
    return [line for line in done.stdout.splitlines() if 'mmr-pytest-' in line]


def test_the_three_directories_are_removed_when_the_process_ends():
    made = _a_process_that_loads_the_harness()

    assert len(made) == 3 and len(set(made)) == 3, made
    assert [path for path in made if os.path.exists(path)] == []


def test_this_process_has_its_own_and_they_exist_while_it_runs():
    """Removal is at exit, not before: the suite's own directories are there
    for every test - and are not the other process's."""
    mine = [os.environ['MMR_CACHE_DIR'], os.environ['MMR_GATEWAY_RECOVERY_DIR'],
            os.path.dirname(os.environ['MMR_PRIVATE_VALUES_FILE'])]

    assert all(os.path.isdir(path) for path in mine), mine
    assert not set(mine) & set(_a_process_that_loads_the_harness())


def test_a_forked_child_does_not_take_its_parents_directory(tmp_path):
    import conftest

    kept = tmp_path / 'kept'
    kept.mkdir()
    conftest._remove_scratch_dir(str(kept), owner=os.getpid() + 1)     # as a child would call it
    assert kept.is_dir()

    conftest._remove_scratch_dir(str(kept), owner=os.getpid())
    assert not kept.exists()
    conftest._remove_scratch_dir(str(kept), owner=os.getpid())         # already gone: no error
