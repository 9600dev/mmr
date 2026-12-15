"""Every Python file of the repository compiles without a warning (BUG-443).

Python reports some mistakes when it COMPILES a file, as a warning, and goes
on: an invalid escape sequence in an ordinary string (``'\\('`` written for a
regular expression), ``is`` with a literal, a call of something that cannot
be called. Each is a warning in the interpreter the project runs and an
error in a later one - and a test file that does not compile is not
collected, so its tests stop running without one of them failing.

tests/test_rebalance_fills.py had one such line: a ``pytest.raises(...,
match=...)`` pattern with a backslash-parenthesis in an ordinary string. It
scrolled past in the warnings summary of every run. This test compiles every
tracked Python file - tests/, trader/, scripts/, strategies/, pycron/, web/,
skills/, research/ and the root - in memory, with every warning recorded,
and fails on the first one, naming the file and the line.

Nothing is imported, run or written: ``compile`` is given the file's bytes,
so no ``trader`` module is loaded and no ``__pycache__`` entry is made.

What is recorded is what is raised WHILE A FILE COMPILES, and until 2026-12-15
that could be something of another test. In one process of a full run of the
suite this test failed with one "compile problem", and passed alone:

    tests/agent_surface_harness.py:730: ResourceWarning: unclosed event loop
    <_UnixSelectorEventLoop running=False closed=False debug=False>

Neither half of "agent_surface_harness.py:730" is where that came from. The
file is the one that was compiling; the line is asyncio's own (the warning in
``BaseEventLoop.__del__``, asyncio/base_events.py). An event loop that an
earlier test of the process had left unclosed, in a reference cycle, was
freed by the cycle collector, which takes its turn at whatever allocation it
happens to - here, during that file's ``compile`` - and asyncio says so when
a loop is freed unclosed. Such loops are made by eventkit for a synchronous
test that drives an ``IB`` object with no event loop set for its thread, and
nothing closes them. The file that ran just before this one in that process,
tests/test_snapshot_with_live_stream.py, left one, and closes its own now;
other files still leave theirs. So the cycle collector is held while a file compiles
(``the_collector_held``): what other tests left behind is freed before or
after, never inside the recording. Nothing that is recorded is filtered.
"""

import asyncio
import builtins
import contextlib
import gc
import pathlib
import subprocess
import sys
import warnings
import weakref

from typing import List

import pytest


REPO = pathlib.Path(__file__).resolve().parent.parent

# One file of each place the list has to reach: a list that left one of them
# out would let the next warning there through with this test green.
MUST_BE_COMPILED = (
    'tests/test_rebalance_fills.py',
    'trader/trading/trading_runtime.py',
    'scripts/ty_gate.py',
    'pycron/pycron.py',
    'web/app.py',
)

# Directories that hold tracked Python today; each must contribute a file.
MUST_BE_REACHED = ('tests', 'trader', 'scripts', 'strategies', 'pycron', 'web', 'skills', 'research')


@contextlib.contextmanager
def the_collector_held():
    """The cycle collector does not take its turn in here (and is as it was afterwards): the
    finalizer of something an EARLIER test left behind does not run while a file compiles."""
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        yield
    finally:
        if was_enabled:
            gc.enable()


def compile_problems(source: bytes, name: str) -> List[str]:
    """What compiling ``source`` complains about: every warning and a syntax error, one line each."""
    problems: List[str] = []
    with warnings.catch_warnings(record=True) as caught, the_collector_held():
        warnings.simplefilter('always')
        try:
            compile(source, name, 'exec', dont_inherit=True)
        except (SyntaxError, ValueError) as error:
            line = getattr(error, 'lineno', None)
            problems.append(f'{name}:{line if line is not None else "?"}: does not compile: {error}')
    for warning in caught:
        problems.append(f'{name}:{warning.lineno}: {warning.category.__name__}: {warning.message}')
    return problems


def tracked_python_files() -> List[str]:
    """The repository's tracked ``*.py`` files, relative to its root, as git lists them."""
    try:
        listed = subprocess.run(['git', 'ls-files', '-z', '--', '*.py'], cwd=REPO, capture_output=True,
                                timeout=60, check=True).stdout
    except (OSError, subprocess.SubprocessError):
        pytest.skip('not a git checkout: the tracked-file list is unavailable')
    names = [name.decode('utf-8', 'surrogateescape') for name in listed.split(b'\0') if name]
    if not names:
        pytest.skip('not a git checkout: the tracked-file list is unavailable')
    return names


def test_every_tracked_python_file_compiles_without_a_warning():
    names = tracked_python_files()

    # The list is the whole repository, not the part somebody thought of.
    missing = [name for name in MUST_BE_COMPILED if name not in names]
    assert not missing, f'the tracked-file list leaves out {missing}: this test would not see a warning there'
    unreached = [top for top in MUST_BE_REACHED if not any(name.startswith(top + '/') for name in names)]
    assert not unreached, f'no tracked Python file under {unreached}: the list is not the repository'
    assert any('/' not in name for name in names), 'no tracked Python file at the root: the list is not the repository'
    assert len(names) > 1000, f'only {len(names)} tracked Python files: the list is not the repository'

    problems: List[str] = []
    compiled = 0
    for name in names:
        path = REPO / name
        if not path.is_file():
            continue  # tracked and deleted in this working tree: there is nothing to compile
        problems.extend(compile_problems(path.read_bytes(), name))
        compiled += 1

    assert compiled > 1000, f'only {compiled} of {len(names)} tracked Python files were there to compile'
    assert not problems, (
        f'{len(problems)} compile problem(s) in tracked Python files - a warning here is an error in a later '
        f'Python, and a test file that does not compile is not collected:\n  ' + '\n  '.join(problems))


@pytest.mark.parametrize('source, expected', [
    # The defect itself: a regular expression written as an ordinary string.
    (b"import re\nPATTERN = re.compile('status \\(Unknown\\)')\n", 'stand_in.py:2: SyntaxWarning'),
    # Another compile-time warning, so the check is not one about escapes only.
    (b"def same(x):\n    return x is 'a'\n", 'stand_in.py:2: SyntaxWarning'),
    # A file that does not compile at all is a problem too, never a pass.
    (b"def broken(:\n    pass\n", 'stand_in.py:1: does not compile'),
])
def test_the_check_reports_a_file_that_compiles_with_a_complaint(source, expected):
    """Without this, a check that hears nothing passes the test above on any tree."""
    problems = compile_problems(source, 'stand_in.py')
    assert len(problems) == 1 and problems[0].startswith(expected), problems


def test_the_check_reports_every_complaint_of_a_file_and_none_for_a_clean_one():
    two = b"A = '\\('\nB = 1\nC = '\\)'\n"
    assert [problem.split(': ')[0] for problem in compile_problems(two, 'stand_in.py')] == [
        'stand_in.py:1', 'stand_in.py:3']
    # The same text as raw strings - the repair - is clean, and so is asking twice
    # (a warning must not be heard once per process and then swallowed).
    assert compile_problems(two, 'stand_in.py') == compile_problems(two, 'stand_in.py')
    assert compile_problems(b"A = r'\\('\nB = 1\nC = r'\\)'\n", 'stand_in.py') == []


# ---------------------------------------------------------------------------
# What an earlier test left behind is not a compile problem
# ---------------------------------------------------------------------------

UNCLOSED = 'unclosed event loop'


def _left_unclosed_for_the_collector():
    """What an earlier test of the process leaves behind: an event loop that was never closed,
    in a reference cycle - so nothing frees it but the cycle collector - and old by now (it
    has survived a collection), as an earlier test's is. Returns a weak reference to it:
    dead once the loop has been freed."""
    loop = asyncio.new_event_loop()
    loop.held_by_itself = loop                       # type: ignore[attr-defined]
    gc.collect()
    return weakref.ref(loop)


def _compile_as_the_collector_takes_its_turn(*args, **kwargs):
    """``compile``, during which the cycle collector takes its turn - as it does at whatever
    allocation it happens to, unless it is held."""
    if gc.isenabled():
        gc.collect()
    return builtins.compile(*args, **kwargs)


def _free_what_is_left(left) -> None:
    """A test of this file leaves no unclosed loop behind for the tests after it."""
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', ResourceWarning)
        gc.collect()
    assert left() is None


def test_premise_an_unclosed_loop_freed_inside_a_recording_is_heard_there_as_asyncios_own_line():
    """The recorded failure, with nothing of this file's check in the way: the warning is
    raised when the collector frees the loop, wherever that is, and its line is a line of
    asyncio - the "730" that read as a line of the file that was compiling."""
    left = _left_unclosed_for_the_collector()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        gc.collect()
    assert left() is None
    heard = [warning for warning in caught if UNCLOSED in str(warning.message)]
    assert heard and all(warning.category is ResourceWarning for warning in heard)
    assert all(pathlib.Path(warning.filename).name == 'base_events.py' for warning in heard)


def test_what_an_earlier_test_left_for_the_collector_is_not_heard_as_a_compile_problem(monkeypatch):
    left = _left_unclosed_for_the_collector()
    monkeypatch.setattr(sys.modules[__name__], 'compile', _compile_as_the_collector_takes_its_turn, raising=False)
    try:
        assert gc.isenabled(), 'control: the collector is not running in this process: nothing would be tested'
        assert compile_problems(b'A = 1\n', 'stand_in.py') == []
        assert left() is not None, 'control: the loop was freed before the file compiled: nothing was tested'
        assert gc.isenabled(), 'the collector was not given back'
    finally:
        _free_what_is_left(left)


def test_the_collector_is_left_as_it_was_found_also_when_a_file_does_not_compile():
    was_enabled = gc.isenabled()
    try:
        for enabled in (True, False):
            (gc.enable if enabled else gc.disable)()
            assert compile_problems(b"def broken(:\n    pass\n", 'stand_in.py') != []
            assert gc.isenabled() is enabled
    finally:
        (gc.enable if was_enabled else gc.disable)()


def test_a_warning_raised_while_a_file_compiles_is_recorded_whatever_raises_it(monkeypatch):
    """Holding the collector is not a filter: the check still records EVERY warning that is
    raised while a file compiles - a ResourceWarning with another file's name included."""
    def compile_and_complain(*args, **kwargs):
        warnings.warn_explicit('unclosed something', ResourceWarning, 'somewhere_else.py', 730)
        return builtins.compile(*args, **kwargs)

    monkeypatch.setattr(sys.modules[__name__], 'compile', compile_and_complain, raising=False)
    assert compile_problems(b'A = 1\n', 'stand_in.py') == ['stand_in.py:730: ResourceWarning: unclosed something']
