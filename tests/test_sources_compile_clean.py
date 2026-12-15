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
"""

import pathlib
import subprocess
import warnings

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


def compile_problems(source: bytes, name: str) -> List[str]:
    """What compiling ``source`` complains about: every warning and a syntax error, one line each."""
    problems: List[str] = []
    with warnings.catch_warnings(record=True) as caught:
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
