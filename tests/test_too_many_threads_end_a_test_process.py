"""tests/thread_guard.py: a test process with hundreds of threads ends itself and says which test it was."""

import os
import subprocess
import sys
import threading
from pathlib import Path

import thread_guard

TESTS = Path(__file__).resolve().parent


def test_this_process_is_watched():
    assert [thread.name for thread in threading.enumerate()].count('thread-guard') == 1 and thread_guard.report() == ''


def test_a_process_with_too_many_ends_and_names_the_test_and_the_threads():
    script = (f'import sys, threading, time; sys.path.insert(0, {str(TESTS)!r}); import thread_guard\n'
              'thread_guard.install(limit=20)\n'
              'for n in range(40): threading.Thread(target=time.sleep, args=(30,), name=f"leak-{n}", daemon=True).start()\n'
              'time.sleep(30)')
    ended = subprocess.run([sys.executable, '-c', script], capture_output=True, text=True, timeout=25,
                           env={**os.environ, 'PYTEST_CURRENT_TEST': 'tests/test_x.py::test_y (call)'})
    assert ended.returncode == thread_guard.STATUS
    assert 'the limit of the suite is 20' in ended.stderr and 'x leak' in ended.stderr and 'tests/test_x.py::test_y' in ended.stderr
