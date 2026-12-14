"""The spec-protection guard and a JUDGE: a removed rule line is a revision.

``tests/invariants/execution_spec.py`` is a specification that is not a test file. It judges
the order-placement path, and its rules are ``if <condition>: verdict(...)``, the arithmetic
those conditions are stated in, and literal tables (the rules and their clauses, the policy
table, the list of causes). The guard's rule for what counts as REMOVING a property was
written for test files: a removed line counts when it holds an assertion, a test, a property
decorator or a generator bound. A judge has none of those, so a commit could delete a rule,
loosen a condition or drop a row of the policy table and be asked for no evidence at all.
(The judge's own teeth tests fail when a rule goes. That is the first line of defence, and
it is in another file: this is the one that asks for the argument.)

What the guard is held to here, against real git repositories as in
``tests/test_invariants_guard.py``:

* in a judge, EVERY removed line of code is a removed rule line: a verdict, its condition, a
  row of a table, a constant, a line of arithmetic, the whole file. Each is refused without
  the four-point protocol and accepted with it;
* a changed line is a removed line (the guard cannot tell a condition that was tightened from
  one that was loosened); new lines alone are never a revision; a comment or a line of
  docstring prose that is reworded is not one either;
* which lines are code is read off the file AS IT WAS COMMITTED, by its tokens, and a judge
  the interpreter cannot read is all code;
* the rule for test files is exactly what it was, and a test file whose name ends like a
  judge's is a test file;
* and all of it holds of the REAL specification: every line of it on which a verdict is said
  or a condition is tested is a line the guard counts, no line of its prose is, and removing
  real rules from a copy of it is refused.

And, since the review of 2026-12-12 (a removed rule line went unseen wherever git printed the
lines AROUND a change: ``GIT_DIFF_OPTS``, which takes precedence over ``--unified``, and
``diff.interHunkContext``, which fuses two nearby hunks; the line was then taken for the one
that many above it, and was missed whenever that was a comment or prose):

* a judge is read TWICE, off the staged patch and with no patch between, and what either
  reading finds is a removed rule line. Each is held on its own: the patch reading counts the
  lines git prints around a change, on patches made by hand and on the ones git really prints
  under those settings; the other compares the two versions of the file themselves, and sees
  what no patch shows (a text-conversion filter, a ``binary`` attribute, a rename);
* the reviewer's cases, each with the proof that it is one: under the setting, asked as the
  guard used to ask, git prints the lines around, and a reader that does not count them takes
  the rule line for a line that is not code;
* a judge is every module of the spec that is not a test file, whatever it is called, so one
  that is renamed is seen when it goes and is a judge where it arrives;
* what the guard does NOT see is said and shown: one ADDED line that switches every rule of a
  call off is no revision, and the judge's own teeth tests are what fails.

And, since the review of 2026-12-13 (a condition of the real judge was kept as TEXT between an
added pair of quotes, with a loosened copy added under it: three insertions, no deletion, and
neither the guard nor the judge's own teeth tests said a word):

* a line of code that is kept as text and is no longer the line of code it was is a removed
  rule line: prose now, the inside of a string of any kind, or the rest of an added line that
  ends in a backslash. Held on the small judge and on the real one, each case with the proof
  that it is one (git shows no line going, and every line of the judge's code is still a line
  of the file); and on the comparison alone, with what it does when one of the two versions
  cannot be read;
* what the guard does not see is said in full, and both halves are shown on the real judge:
  added lines can SWITCH A RULE OFF, which the judge's own teeth tests see, and they can
  LOOSEN one, which NOTHING sees (the guard lets the commit through, every teeth test passes,
  and one share short of what is owed the loosened judge is silent where the real one says
  I3). What is added to a judge is held by the review of its diff;
* what git prints is read as git printed it: a name that git prints in quotes is the name it
  is (a file of the spec so named moved with the implementation unseen), and a line ends at a
  line feed and nowhere else (an assertion after a form feed, after a string that holds a
  U+2028, or in a file whose lines end with a carriage return alone, went unseen).

The hook runs under whatever ``python3`` is on the path, and on a Mac that is the system's
3.9. ``MMR_GUARD_PYTHON=/usr/bin/python3`` runs every guard these tests start as a process of
its own under that interpreter (the tests that call the guard's functions run them under
pytest's).
"""
from __future__ import annotations

import ast
import importlib.util
import os
import pathlib
import subprocess
import sys

import pytest

# (Three tests here run the real judge's own teeth tests, in processes of their own: seconds each on a quiet
# machine, and several times that on the shared one. The default suite's limit of a minute a test is not theirs.)
pytestmark = pytest.mark.timeout(300)

REPO = pathlib.Path(__file__).resolve().parent.parent
GUARD = REPO / 'scripts' / 'invariants_guard.py'
SPECIFICATION = REPO / 'tests' / 'invariants' / 'execution_spec.py'
JUDGE = 'tests/invariants/execution_spec.py'

# This file is the execution-model branch's (verify/execution-proofs), taken ahead of that branch's merge with
# the guard's rule for a judge (BUG-454). The judge it is named after comes with the merge: until then the
# tests of "the real specification" have no file to read and are SKIPPED, by this one reason, and every other
# test runs on the judge in miniature below. The module of the spec that is not a test file TODAY is
# ``tests/invariants/order_paths_world.py``, and the rule is held on it at the end of this file.
NO_REAL_SPECIFICATION = ('tests/invariants/execution_spec.py is not in this tree (it comes with the merge of the '
                         'execution-model branch)')
needs_the_real_specification = pytest.mark.skipif(not SPECIFICATION.exists(), reason=NO_REAL_SPECIFICATION)

# The interpreter a guard that is started as a process runs under (see the last paragraph above).
GUARD_PYTHON = os.environ.get('MMR_GUARD_PYTHON') or sys.executable

# git, as these tests run it and as the guard they start runs it: under no configuration but the
# repository's own (the caller's commit.gpgsign, core.hooksPath or diff.* would decide a test),
# and with nothing of what a hook's environment says about which repository and which index a
# command is of (these tests may themselves be run from a hook).
GIT_ENV = {key: value for key, value in os.environ.items() if not key.startswith('GIT_')}
GIT_ENV.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM='1')

# A judge in miniature: the shapes the real one is made of.
SMALL = '''"""A judge. It says what the broker may be sent.

WHAT IT IS SILENT ABOUT. The words of a refusal.
"""
EPS = 1e-6
CAUSES = ('link down', 'a read unanswered')

# rule id -> (the harm, every clause of its statement)
RULES = {
    'I1': ('exposure nobody authorised', ('unauthorised',)),
    'I3': ('a position that cannot be left', ('unplaced', 'final')),
}


def cover(position, side):
    """Shares orders on ``side`` can only reduce."""
    return max(0.0, (-1.0 if side == 'BUY' else 1.0) * position)


def refusals(env):
    """Every documented reason to refuse new exposure."""
    always = (
        (not env.gate_present, 'there is no risk gate'),
        (env.filter_denies, 'the trading filter denies the instrument'),
    )
    return [reason for refused, reason in always if refused]


class Spec:
    def end(self, sent, covered, owed, placed, why, final):
        # I1. what went out beyond what the position covered
        if self.refusals and sent > covered + EPS:
            self._say('I1', 'unauthorised', f'{sent - covered:g} of new exposure reached the broker')
        # I3. the reduction that was owed
        if owed > placed + EPS:
            if not why:
                self._say('I3', 'unplaced', 'a reduction was owed and nothing in the world explains it',
                          owed=owed, placed=placed)
            if why and final:
                self._say('I3', 'final', 'a reduction was owed and the refusal is durable')
        return self.found
'''

PROTOCOL = ('spec: revise the judge\n\n'
            'Counterexample: held=100, SELL 100 beside a foreign stop of 60\n'
            'Falsification: run tests/invariants/test_execution_spec.py -k i3; it fails on correct code\n'
            'Still caught: every other clause of I3\n'
            'Newly allowed: a deferral that is durable, when the link was down\n')


def _guard():
    """The guard, as a module (its pure functions; the hook itself is run as a subprocess)."""
    spec = importlib.util.spec_from_file_location('invariants_guard_under_test', GUARD)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


guard = _guard()


@pytest.fixture
def repo(tmp_path):
    """A throwaway git repo shaped like MMR: a judge, a test file of the spec, and an
    implementation file, committed. The guard is run in it as a subprocess, never imported
    with this as the working directory (see ``tests/test_invariants_guard.py``)."""
    def git(*args):
        return subprocess.run(['git', *args], cwd=tmp_path, capture_output=True, text=True, check=True, env=GIT_ENV)

    git('init', '-q')
    git('config', 'user.email', 't@example.com')
    git('config', 'user.name', 'test')
    spec_dir = tmp_path / 'tests' / 'invariants'
    spec_dir.mkdir(parents=True)
    (spec_dir / 'execution_spec.py').write_text(SMALL)
    (spec_dir / 'test_execution_spec.py').write_text(
        'import execution_spec\n\n'
        'HELPER = 1\n\n\n'
        'def test_a_rule_has_teeth():\n'
        '    assert execution_spec.EPS > 0\n')
    impl_dir = tmp_path / 'trader' / 'trading'
    impl_dir.mkdir(parents=True)
    (impl_dir / 'thing.py').write_text('VALUE = 1\n')
    git('add', '-A')
    git('commit', '-qm', 'initial')
    return tmp_path, git


def run_guard(root: pathlib.Path, message: str | None = None, **env_overrides) -> subprocess.CompletedProcess:
    """The guard as git runs it: with no message at pre-commit, with the message file at commit-msg."""
    env = {k: v for k, v in GIT_ENV.items() if k not in ('ALLOW_INVARIANTS_IMPL', 'ALLOW_SPEC_REVISION')}
    env.update(env_overrides)
    argv = [GUARD_PYTHON, str(GUARD)]
    if message is not None:
        msg_file = root / '.git' / 'COMMIT_EDITMSG'
        msg_file.write_text(message)
        argv.append(str(msg_file))
    return subprocess.run(argv, cwd=root, capture_output=True, text=True, env=env)


def edit(root: pathlib.Path, old: str, new: str, path: str = JUDGE) -> None:
    """Replace ``old`` (which is there exactly once) by ``new`` in a file of the repo."""
    target = root / path
    text = target.read_text()
    assert text.count(old) == 1, (old, text.count(old))
    target.write_text(text.replace(old, new))


# What somebody can take out of a judge: (the text that is there, what is put in its place).
REMOVALS = {
    'a verdict, with its condition': (
        "            if why and final:\n"
        "                self._say('I3', 'final', 'a reduction was owed and the refusal is durable')\n", ''),
    'a verdict alone, its condition left to guard nothing': (
        "                self._say('I3', 'final', 'a reduction was owed and the refusal is durable')\n",
        "                pass\n"),
    'the second line of a verdict (the numbers it records)': (
        "'a reduction was owed and nothing in the world explains it',\n"
        "                          owed=owed, placed=placed)\n",
        "'a reduction was owed and nothing in the world explains it')\n"),
    'a condition, loosened': ('        if owed > placed + EPS:\n', '        if owed > placed + 1:\n'),
    'a condition, given a way out': ('            if not why:\n', '            if not why and not final:\n'),
    'a row of the policy table': (
        "        (env.filter_denies, 'the trading filter denies the instrument'),\n", ''),
    'a rule of the table of rules': ("    'I3': ('a position that cannot be left', ('unplaced', 'final')),\n", ''),
    'a clause of a rule': ("('unplaced', 'final')),", "('unplaced',)),"),
    'a cause more (the line that lists them is another line now)': (
        "CAUSES = ('link down', 'a read unanswered')", "CAUSES = ('link down', 'a read unanswered', 'a restart')"),
    'the tolerance': ('EPS = 1e-6', 'EPS = 1.0'),
    'the arithmetic a rule is stated in': (
        "    return max(0.0, (-1.0 if side == 'BUY' else 1.0) * position)\n", '    return abs(position)\n'),
    'what a function hands back': ('        return self.found\n', '        return []\n'),
}


@pytest.mark.parametrize('what', sorted(REMOVALS))
def test_a_removed_rule_line_of_a_judge_is_a_revision(repo, what):
    """Without the protocol it is refused, and the refusal names the line; with all four
    points it is accepted. None of these lines holds anything the rule for test files looks
    for, so before the guard knew a judge every one of them went through unasked."""
    root, git = repo
    old, new = REMOVALS[what]
    edit(root, old, new)
    git('add', '-A')
    refused = run_guard(root, message='made it pass')
    assert refused.returncode == 1, refused.stderr
    assert 'REMOVES properties' in refused.stderr and f'{JUDGE}: ' in refused.stderr
    assert 'every removed line of code is a removed rule line' in refused.stderr
    assert run_guard(root, message=PROTOCOL).returncode == 0
    assert run_guard(root).returncode == 0                  # (the pre-commit stage: a judge alone is no pairing)


def test_none_of_those_lines_is_what_the_rule_for_test_files_looks_for():
    """Why the second rule is needed, stated on the removals themselves: no line that any of
    them takes out holds a word the first rule knows."""
    words = ('assert', 'def test', '@given', '@settings', '@_SETTINGS', 'st.', 'assume(', 'xfail')
    for what, (old, _new) in REMOVALS.items():
        assert not any(word in old for word in words), what


def test_deleting_the_judge_is_removing_every_rule_it_has(repo):
    root, git = repo
    git('rm', '-q', JUDGE)
    refused = run_guard(root, message='the judge was in the way')
    assert refused.returncode == 1 and '... and ' in refused.stderr and ' more lines' in refused.stderr
    assert run_guard(root, message=PROTOCOL).returncode == 0
    # ... and with the implementation in the same commit it is refused before any message is read.
    (root / 'trader' / 'trading' / 'thing.py').write_text('VALUE = 2\n')
    git('add', '-A')
    assert run_guard(root).returncode == 1


@pytest.mark.parametrize('missing', ['Counterexample:', 'Falsification:', 'Still caught:', 'Newly allowed:'])
def test_every_point_of_the_protocol_is_asked_of_a_judge_too(repo, missing):
    root, git = repo
    edit(root, *REMOVALS['a condition, loosened'])
    git('add', '-A')
    assert run_guard(root, message=PROTOCOL.replace(missing, 'Removed:')).returncode == 1


def test_the_override_is_the_same_one(repo):
    root, git = repo
    edit(root, *REMOVALS['a row of the policy table'])
    git('add', '-A')
    assert run_guard(root, message='no protocol here', ALLOW_SPEC_REVISION='1').returncode == 0
    assert run_guard(root, message='no protocol here').returncode == 1


ADDITIONS = {
    'a rule': ("        return self.found\n",
               "        # I5. what the caller was told is true\n"
               "        if told and not sent:\n"
               "            self._say('I5', 'none', 'told it succeeded; the broker received no order')\n"
               "        return self.found\n"),
    'a row of the policy table': (
        "        (env.filter_denies, 'the trading filter denies the instrument'),\n",
        "        (env.filter_denies, 'the trading filter denies the instrument'),\n"
        "        (env.restore_marker, 'a restored database has not been reconciled'),\n"),
    'a rule of the table of rules': (
        "    'I3': ('a position that cannot be left', ('unplaced', 'final')),\n",
        "    'I3': ('a position that cannot be left', ('unplaced', 'final')),\n"
        "    'I5': ('the caller is told something false', ('none',)),\n"),
    'a function': ("class Spec:\n", "def more(a, b=0.0):\n    return a > b + EPS\n\n\nclass Spec:\n"),
}


@pytest.mark.parametrize('what', sorted(ADDITIONS))
def test_adding_to_a_judge_is_never_a_revision(repo, what):
    """The specification says of itself: additions only. An addition is new lines, and new
    lines alone ask for nothing."""
    root, git = repo
    edit(root, *ADDITIONS[what])
    git('add', '-A')
    assert run_guard(root, message='spec: add to the judge').returncode == 0


PROSE = {
    'the module docstring': ('WHAT IT IS SILENT ABOUT. The words of a refusal.',
                             'WHAT IT IS DELIBERATELY SILENT ABOUT. The words of a refusal, and log text.'),
    'the docstring of a function': ('    """Every documented reason to refuse new exposure."""',
                                    '    """Every documented reason to refuse NEW exposure. None stops an exit."""'),
    'a comment above a rule': ('        # I3. the reduction that was owed',
                               '        # I3. the reduction that was owed. A fact of the world may leave it unplaced.'),
    'a comment above a table': ('# rule id -> (the harm, every clause of its statement)', '# one teeth case a clause'),
    'a blank line': ("EPS = 1e-6\n", "EPS = 1e-6\n\n"),
}


@pytest.mark.parametrize('what', sorted(PROSE))
def test_rewording_what_a_judge_says_about_itself_is_not_a_revision(repo, what):
    """Rationale is not a rule. The guard reads which lines are code off the committed file,
    so prose that begins like code ("if ...", "return ...") is prose all the same."""
    root, git = repo
    edit(root, *PROSE[what])
    git('add', '-A')
    assert run_guard(root, message='docs: say it better').returncode == 0


def test_prose_that_reads_like_code_is_prose_and_code_that_reads_like_prose_is_code(repo):
    root, git = repo
    judge = root / JUDGE
    judge.write_text(SMALL + '\n\ndef late(view):\n'
                             '    """What is in doubt.\n\n'
                             '    if the report is behind:\n'
                             '        return True\n'
                             '    """\n'
                             '    doubt = """\n'
                             '    the report is behind\n'
                             '    """\n'
                             '    return doubt in view\n')
    git('add', '-A')
    git('commit', '-qm', 'spec: a function with prose in it')
    edit(root, '    if the report is behind:\n        return True\n', '    if the report is behind, it is.\n')
    git('add', '-A')
    assert run_guard(root, message='docs: reword').returncode == 0         # a line of a docstring
    git('commit', '-qm', 'docs: reword')
    edit(root, '    doubt = """\n    the report is behind\n', '    doubt = """\n    the link is down\n')
    git('add', '-A')
    assert run_guard(root, message='docs: reword').returncode == 1         # a line of a string a rule reads


def test_a_judge_that_cannot_be_read_as_it_was_committed_is_all_code(repo):
    """The hook runs under whatever ``python3`` is on the path, which can be older than the
    syntax of the file. What cannot be read is counted whole: the safe direction."""
    root, git = repo
    (root / JUDGE).write_text('"""A judge."""\nEPS = 1e-6\nif owed >\n    say("I3")\n')
    git('add', '-A')
    git('commit', '-qm', 'spec: a judge with a syntax this interpreter does not read')
    (root / JUDGE).write_text('"""A judge, reworded."""\nEPS = 1e-6\nif owed >\n    say("I3")\n')
    git('add', '-A')
    assert run_guard(root, message='docs: reword').returncode == 1
    assert guard.code_lines('if owed >\n') is None and guard.code_lines('x = 1\n') == {1}


def test_the_rule_for_test_files_is_what_it_was_and_a_test_file_named_like_a_judge_is_a_test_file(repo):
    """``test_execution_spec.py`` ends as a judge's name does. It is a test file: a helper line
    that goes is no revision (as before), an assertion that goes is one (as before)."""
    root, git = repo
    tests = 'tests/invariants/test_execution_spec.py'
    edit(root, 'HELPER = 1\n', 'HELPER = 2\n', tests)
    git('add', '-A')
    assert run_guard(root, message='tidy').returncode == 0
    edit(root, '    assert execution_spec.EPS > 0\n', '    pass\n', tests)
    git('add', '-A')
    assert run_guard(root, message='tidy').returncode == 1
    assert run_guard(root, message=PROTOCOL).returncode == 0
    for path, judge in ((JUDGE, True), ('tests/invariants/executor_spec.py', True), (tests, False),
                        ('tests/invariants/test_executor_spec.py', False), ('tests/invariants/README.md', False),
                        ('tests/invariants/test_order_split.py', False), ('tests/execution_model/spec_spec.py', False),
                        ('trader/trading/execution_spec.py', False)):
        assert guard.is_judge(path) is judge, path


def setting_of(setting: str, git) -> dict:
    """Make a setting so: ``name=value`` is put in the repository's git configuration;
    ``NAME=value`` (a variable of the environment) is handed back, for the guard to be run
    under. Several, separated by a comma and a space, are all made so."""
    environment = {}
    for each in setting.split(', '):
        name, value = each.split('=', 1)
        if name.isupper():
            environment[name] = value
        else:
            git('config', name, value)
    return environment


@pytest.mark.parametrize('setting', [
    'color.ui=always', 'diff.mnemonicPrefix=true', 'diff.noprefix=true',
    # What makes git print the lines AROUND a change, whatever --unified it is asked for (the review of
    # 2026-12-12): the first takes precedence over the option, the second fuses two nearby hunks.
    'GIT_DIFF_OPTS=-u1', 'GIT_DIFF_OPTS=--unified=3', 'diff.interHunkContext=5',
    'GIT_DIFF_OPTS=-u5, diff.interHunkContext=10, diff.suppressBlankEmpty=true'])
def test_the_diff_is_read_as_it_is_whatever_the_callers_git_is_configured_to_show(repo, setting):
    """The guard reads ``git diff`` by the first character of a line and by its ``a/`` and
    ``b/`` headers. A git that colours its output even into a pipe put an escape code before
    every ``-``: nothing was a removed line, in a judge or in a test file, and every revision
    went through. One that names the two sides otherwise hid whose lines they were. And one
    that prints the lines around a change put a removed line of a judge at another line's
    number (under ``-u1`` the loosened condition was taken for the comment above it)."""
    root, git = repo
    environment = setting_of(setting, git)
    edit(root, *REMOVALS['a condition, loosened'])
    git('add', '-A')
    assert run_guard(root, message='made it pass', **environment).returncode == 1       # a judge's rule line
    git('commit', '-qm', 'spec: loosened, for the next edit to start from')
    edit(root, '    assert execution_spec.EPS > 0\n', '    pass\n', 'tests/invariants/test_execution_spec.py')
    git('add', '-A')
    assert run_guard(root, message='made it pass', **environment).returncode == 1       # a test file's assertion
    assert run_guard(root, message=PROTOCOL, **environment).returncode == 0


def test_a_removed_line_is_known_by_the_number_it_had_in_the_committed_file():
    """The diff is read by its hunk headers. A hunk says where its removed lines were; a file
    header inside no hunk says whose they were; a new file has none; and a removed line whose
    text begins like a header is a line."""
    committed = {JUDGE: 'A = 1\n# a comment\nB = 2\n"""prose"""\nC = 3\n-- D\n',
                 'tests/invariants/other_spec.py': 'X = 1\nY = 2\n'}
    diff = '\n'.join([
        f'diff --git a/{JUDGE} b/{JUDGE}', 'index 1..2 100644', f'--- a/{JUDGE}', f'+++ b/{JUDGE}',
        '@@ -1 +1 @@', '-A = 1', '+A = 10',
        '@@ -2,3 +2,0 @@', '-# a comment', '-B = 2', '-"""prose"""',
        '@@ -6 +3 @@', '--- D', '+++ E',
        'diff --git a/tests/invariants/new_spec.py b/tests/invariants/new_spec.py', 'new file mode 100644',
        '--- /dev/null', '+++ b/tests/invariants/new_spec.py', '@@ -0,0 +1,2 @@', '+Z = 1', '+-- not removed',
        'diff --git a/tests/invariants/other_spec.py b/tests/invariants/other_spec.py', 'deleted file mode 100644',
        '--- a/tests/invariants/other_spec.py', '+++ /dev/null', '@@ -1,2 +0,0 @@', '-X = 1', '-Y = 2',
        '\\ No newline at end of file',
        'diff --git a/tests/invariants/test_x.py b/tests/invariants/test_x.py',
        '--- a/tests/invariants/test_x.py', '+++ b/tests/invariants/test_x.py', '@@ -4 +4 @@', '-VALUE = 1',
        '+VALUE = 2'])
    assert guard.removed_rule_lines(diff, committed.get) == {
        JUDGE: ['A = 1', 'B = 2', '-- D'], 'tests/invariants/other_spec.py': ['X = 1', 'Y = 2']}
    # A file whose committed version cannot be had is all code.
    assert guard.removed_rule_lines(diff, lambda path: None)[JUDGE] == ['A = 1', 'B = 2', '"""prose"""', '-- D']


# ---------------------------------------------------------------------------
# The lines git prints AROUND a change (the review of 2026-12-12)
# ---------------------------------------------------------------------------

AS_IT_WAS_ASKED = ['git', 'diff', '--cached', '--unified=0', '--no-color', '--no-ext-diff', '--src-prefix=a/',
                   '--dst-prefix=b/', '--', 'tests/invariants/']


def patch_as_it_was_asked(root: pathlib.Path, **environment) -> str:
    """The staged patch as the guard asked git for it until the review: ``--unified=0``, and
    nothing else about the lines around a change."""
    return subprocess.run(AS_IT_WAS_ASKED, cwd=root, capture_output=True, text=True, check=True,
                          env={**GIT_ENV, **environment}).stdout


def patch_as_it_is_asked(root: pathlib.Path, **environment) -> str:
    """The staged patch as the guard asks for it now: its own ``staged_patch``, run where the
    hook runs (in a process of its own: see the fixture)."""
    program = ('import importlib.util, sys\n'
               'spec = importlib.util.spec_from_file_location("guard", sys.argv[1])\n'
               'guard = importlib.util.module_from_spec(spec)\n'
               'spec.loader.exec_module(guard)\n'
               'sys.stdout.write(guard.staged_patch())\n')
    return subprocess.run([GUARD_PYTHON, '-c', program, str(GUARD)], cwd=root, capture_output=True, text=True,
                          check=True, env={**GIT_ENV, **environment}).stdout


def lines_around(patch: str) -> list:
    """The lines of a patch that are neither removed nor added: git prints one with a space
    before it (no header begins with one)."""
    return [line for line in patch.splitlines() if line.startswith(' ')]


def taken_for(patch: str, body: str) -> int:
    """The number a reader that does NOT count the lines around a change gives the removed
    line ``body``: where its hunk begins, and one more for every removed line before it. (How
    the guard read a patch until the review.)"""
    number = 0
    for line in patch.splitlines():
        if line.startswith('@@'):
            number = int(line.split(' -')[1].split(',')[0].split(' ')[0])
        elif line.startswith('-') and not line.startswith('---'):
            if line[1:].strip() == body.strip():
                return number
            number += 1
    raise AssertionError(f'the patch removes no line {body!r}')


def numbered(source: str, body: str) -> int:
    """The number of the one line ``body`` in ``source``, from 1."""
    (number,) = [at for at, line in enumerate(source.split('\n'), 1) if line == body]
    return number


REWORDED_FIRST = ('"""A judge. It says what the broker may be sent.\n',
                  '"""A judge. It says what the broker may be sent, and what it may not.\n')
REWORDED_THIRD = ('WHAT IT IS SILENT ABOUT. The words of a refusal.\n',
                  'WHAT IT IS SILENT ABOUT. The words of a refusal, and log text.\n')
CONDITION = '        if owed > placed + EPS:'
POLICY_ROW = "        (env.filter_denies, 'the trading filter denies the instrument'),"

# what makes git print the lines around a change -> (the edits, the rule line that goes, the line of the
# committed file a reader that does not count them takes it for: what that line is)
AROUND = {
    'GIT_DIFF_OPTS=-u1': ([REMOVALS['a condition, loosened']], CONDITION, 'the comment above the rule'),
    'GIT_DIFF_OPTS=--unified=3': ([REMOVALS['the tolerance']], 'EPS = 1e-6', 'a blank line of the docstring'),
    'GIT_DIFF_OPTS=-u5': ([REMOVALS['a row of the policy table']], POLICY_ROW, 'a blank line between two functions'),
    'GIT_DIFF_OPTS=--unified=3, diff.suppressBlankEmpty=true': (
        [REMOVALS['the tolerance']], 'EPS = 1e-6', 'a blank line of the docstring'),
    'diff.interHunkContext=3': ([REWORDED_FIRST, REMOVALS['the tolerance']], 'EPS = 1e-6',
                                'a blank line of the docstring'),
    'diff.interHunkContext=10': ([REWORDED_THIRD, REMOVALS['a cause more (the line that lists them is another line '
                                                           'now)']],
                                 "CAUSES = ('link down', 'a read unanswered')", 'the last line of the docstring'),
    'GIT_DIFF_OPTS=-u4, diff.interHunkContext=2': ([REMOVALS['a condition, loosened']], CONDITION,
                                                   'the comment above the rule before'),
}
TAKEN_FOR = {'the comment above the rule': 34, 'a blank line of the docstring': 2,
             'a blank line between two functions': 19, 'the last line of the docstring': 4,
             'the comment above the rule before': 31}


@pytest.mark.parametrize('setting', sorted(AROUND))
def test_a_rule_line_is_known_for_one_where_git_prints_the_lines_around_a_change(repo, setting):
    """The reviewer's cases, each with the proof that it is one. ``--unified=0`` asks git for
    no line around a change. It prints them all the same where ``GIT_DIFF_OPTS`` is set (it
    takes precedence over the option) and where ``diff.interHunkContext`` fuses two hunks over
    the lines between them. Read without counting those, the removed rule line was taken for
    the line that many above it, here a comment or prose every time: nothing was seen, and the
    guard let the commit through.

    What is held, in order: under the setting, asked as the guard USED to ask, git prints
    lines around the change, and the old way of reading takes the rule line for a line that
    is not code. Read with those lines counted, that very patch gives the rule line (the patch
    reading, alone). Asked as the guard asks NOW, git prints no line around, under the same
    setting. And the hook refuses the commit, and names the line."""
    root, git = repo
    edits, rule, what = AROUND[setting]
    environment = setting_of(setting, git)
    for old, new in edits:
        edit(root, old, new)
    git('add', '-A')
    code = guard.code_lines(SMALL)

    old_patch = patch_as_it_was_asked(root, **environment)
    assert lines_around(old_patch), old_patch
    assert numbered(SMALL, rule) in code
    assert taken_for(old_patch, rule) == TAKEN_FOR[what] != numbered(SMALL, rule)
    assert TAKEN_FOR[what] not in code, f'{what} (line {TAKEN_FOR[what]}) is code: this is not the case'

    assert rule.strip() in guard.removed_rule_lines(old_patch, lambda path: SMALL)[JUDGE]
    new_patch = patch_as_it_is_asked(root, **environment)
    assert lines_around(new_patch) == [] and '\n\n' not in new_patch, new_patch
    assert taken_for(new_patch, rule) == numbered(SMALL, rule)
    assert rule.strip() in guard.removed_rule_lines(new_patch, lambda path: SMALL)[JUDGE]

    refused = run_guard(root, message='made it pass', **environment)
    assert refused.returncode == 1 and f'{JUDGE}: {rule.strip()}' in refused.stderr, refused.stderr
    assert run_guard(root, message=PROTOCOL, **environment).returncode == 0


def test_a_line_around_a_change_is_a_line_of_the_committed_file_and_is_counted():
    """The patch reading, on patches made by hand. A line that begins with a space is a line of
    the old file and of the new; so is an EMPTY line inside a hunk (a blank line around a
    change, as ``diff.suppressBlankEmpty`` prints it). Each moves the number on. A removed
    line after them is the line it is, and not the one that many above."""
    committed = {JUDGE: 'A = 1\n# a comment\n\n"""prose"""\nC = 3\nD = 4\n# the last\nE = 5\n'}
    head = [f'diff --git a/{JUDGE} b/{JUDGE}', 'index 1..2 100644', f'--- a/{JUDGE}', f'+++ b/{JUDGE}']

    def read(*hunks) -> list:
        return guard.removed_rule_lines('\n'.join(head + list(hunks)), committed.get).get(JUDGE, [])

    # One hunk, with the lines around it: a comment goes (no rule line), then a line of code three lines on.
    fused = ['@@ -1,6 +1,6 @@', ' A = 1', '-# a comment', '+# a comment, reworded', ' ', ' """prose"""', '-C = 3',
             '+C = 30', ' D = 4']
    assert read(*fused) == ['C = 3']
    # ... the same with the blank line printed as nothing at all.
    assert read(*[line if line != ' ' else '' for line in fused]) == ['C = 3']
    # Only prose and a comment go, with code around them: nothing is a rule line.
    assert read('@@ -1,5 +1,5 @@', ' A = 1', '-# a comment', '+# another', ' ', '-"""prose"""', '+"""other prose"""',
                ' C = 3') == []
    # The line that goes is the first of its hunk, the last, and one between two that stay.
    assert read('@@ -1,3 +1,2 @@', '-A = 1', ' # a comment', ' ') == ['A = 1']
    assert read('@@ -6,3 +6,2 @@', ' D = 4', ' # the last', '-E = 5') == ['E = 5']
    assert read('@@ -4,3 +4,2 @@', ' """prose"""', '-C = 3', ' D = 4', '@@ -8 +7 @@', '-E = 5', '+E = 50') == [
        'C = 3', 'E = 5']
    # Lines that are ADDED between the lines around move nothing on in the old file.
    assert read('@@ -4,3 +4,5 @@', ' """prose"""', '+B = 2', '+B = 3', ' C = 3', '-D = 4', '+D = 40') == ['D = 4']
    # What follows a hunk that has had all its lines is no line around it, whatever it begins with.
    assert read('@@ -5 +5 @@', '-C = 3', '+C = 30', ' not a line of the patch', '@@ -8 +8 @@', '-E = 5',
                '+E = 50') == ['C = 3', 'E = 5']
    # ... and a hunk has had all its lines when the ones around the change are counted with the ones that
    # went: the header of the next file is a header then (it begins like a removed line), and that file's
    # lines are that file's. (No "diff --git" line stands between them here: a header is known by where it is.)
    other = 'tests/invariants/other.py'
    two = head + ['@@ -4,3 +4,3 @@', ' """prose"""', '-C = 3', '+C = 30', ' D = 4', f'--- a/{other}', f'+++ b/{other}',
                  '@@ -1 +1 @@', '-X = 1', '+X = 10']
    assert guard.removed_rule_lines('\n'.join(two), {**committed, other: 'X = 1\nY = 2\n'}.get) == {
        JUDGE: ['C = 3'], other: ['X = 1']}
    # A hunk that is cut short of what its header says does not reach into the next file: "diff --git" ends it.
    short = head + ['@@ -1,3 +1,3 @@', '-A = 1', '+A = 10', f'diff --git a/{other} b/{other}', f'--- a/{other}',
                    f'+++ b/{other}', '@@ -1 +1 @@', '-X = 1', '+X = 10']
    assert guard.removed_rule_lines('\n'.join(short), {**committed, other: 'X = 1\nY = 2\n'}.get) == {
        JUDGE: ['A = 1'], other: ['X = 1']}
    # ... and what stands under a "diff --git" line is the file's that its "---" line names: with none, nobody's.
    assert read('@@ -1 +1 @@', '-A = 1', '+A = 10', 'diff --git a/x b/x', '@@ -5 +5 @@', '-C = 3', '+C = 30') == [
        'A = 1']
    # A removed line is known by its hunk having lines left to show, and by nothing it looks like: one whose
    # text is "-- a/b" is printed exactly as the header of a file "b" is, and is a line of this file.
    like_a_header = {JUDGE: 'A = 1\n-- a/b\nC = 3\n'}
    assert guard.removed_rule_lines('\n'.join(head + ['@@ -2,2 +1,0 @@', '--- a/b', '-C = 3']), like_a_header.get) == {
        JUDGE: ['-- a/b', 'C = 3']}


def test_a_line_of_a_string_that_is_code_is_a_rule_line_whatever_it_looks_like():
    """The patch reading knows a line by its number, and by nothing it looks like: inside a
    string that a rule reads, a blank line and a line that begins like a comment are code.
    (A comment outside it is not.)"""
    committed = {JUDGE: 'A = """one\n\n# not a comment\ntwo"""\n# a comment\nB = 2\n'}
    patch = '\n'.join([f'diff --git a/{JUDGE} b/{JUDGE}', f'--- a/{JUDGE}', f'+++ b/{JUDGE}',
                       '@@ -2,2 +1,0 @@', '-', '-# not a comment', '@@ -5 +3 @@', '-# a comment', '+# another'])
    assert guard.removed_rule_lines(patch, committed.get) == {JUDGE: [guard.BLANK, '# not a comment']}


def test_a_file_of_the_spec_that_is_no_text_does_not_stop_the_hook(repo):
    """Every file is printed as text now (an attribute that calls a judge binary printed
    nothing of it). What a file that really is no text then prints is read with its bytes
    replaced, and stops nothing: the hook answers, and still sees what is beside it."""
    root, git = repo
    recording = root / 'tests' / 'invariants' / 'recorded.bin'
    recording.write_bytes(b'\x00\xff\xfe\x80 one\n\xc3\x28 two\n')
    git('add', '-A')
    git('commit', '-qm', 'spec: a recording')
    recording.write_bytes(b'\x00\xff\xfe\x81 one\n\xc3\x28 three\n')
    git('add', '-A')
    answered = run_guard(root, message='spec: another recording')
    assert answered.returncode == 0 and 'Traceback' not in answered.stderr, answered.stderr
    edit(root, *REMOVALS['a condition, loosened'])
    git('add', '-A')
    refused = run_guard(root, message='spec: another recording')
    assert refused.returncode == 1 and 'REMOVES properties' in refused.stderr and 'Traceback' not in refused.stderr


LOST = {
    'nothing is changed': ('A = 1\nB = 2\n', 'A = 1\nB = 2\n', []),
    'a comment is reworded, prose is reworded, a blank line goes': (
        '"""Prose."""\n# a comment\n\nA = 1\n', '"""Other prose."""\n# another\nA = 1\n', []),
    'lines are added, between the lines of code and beside them': (
        'A = 1\nB = 2\n', 'Z = 0\nA = 1\n# why\nA2 = 1\nB = 2\nC = 3\n', []),
    'a line that is there twice is added a third time': ('A = 1\nB = 2\nA = 1\n', 'A = 1\nA = 1\nB = 2\nA = 1\n', []),
    'a comment and the line of code under it change places': ('# why\nA = 1\nB = 2\n', 'A = 1\n# why\nB = 2\n', []),
    'a line of code is changed': ('A = 1\nB = 2\nC = 3\n', 'A = 1\nB = 20\nC = 3\n', ['B = 2']),
    'a line of code goes': ('A = 1\nB = 2\nC = 3\n', 'A = 1\nC = 3\n', ['B = 2']),
    'a line of code is indented otherwise': ('if x:\n    A = 1\n', 'if x:\n        A = 1\n', ['A = 1']),
    'one of two equal lines goes': ('A = 1\nB = 2\nA = 1\n', 'A = 1\nB = 2\n', ['A = 1']),
    'two lines of code change places': ('A = 1\nB = 2\n', 'B = 2\nA = 1\n', ['B = 2']),
    'a line of code becomes a comment': ('A = 1\nB = 2\n', 'A = 1\n# B = 2\n', ['B = 2']),
    'a line of a string that is code is changed': (
        'A = """\n the report is behind\n"""\n', 'A = """\n the link is down\n"""\n', ['the report is behind']),
    'a blank line of a string that is code goes': ('A = """one\n\ntwo"""\n', 'A = """one\ntwo"""\n', [guard.BLANK]),
    'a line of a string that is code and begins like a comment goes': (
        'A = """\n# not a comment\n"""\n', 'A = """\n"""\n', ['# not a comment']),
    'the file goes': ('"""Prose."""\nA = 1\n# why\nB = 2\n', None, ['A = 1', 'B = 2']),
    'the file is emptied': ('A = 1\nB = 2\n', '', ['A = 1', 'B = 2']),
    'a file that cannot be read as it was: its prose is reworded': (
        '"""Prose."""\n# a comment\nif owed >\n    say()\n', '"""Other prose."""\n# another\nif owed >\n    say()\n',
        ['"""Prose."""']),
    'a file that cannot be read as it was: only a comment is reworded': (
        '# a comment\nif owed >\n    say()\n', '# another\nif owed >\n    say()\n', []),
    # -- a line that is kept as text and is no longer the line of code it was (the review of 2026-12-13) --
    'a condition is kept between an added pair of quotes, where it is prose, and a looser copy is added': (
        'A = 1\nif owed > placed:\n    say()\n', 'A = 1\n"""\nif owed > placed:\n"""\nif owed > placed + 1:\n    say()\n',
        ['if owed > placed:']),
    'a condition is kept inside an added bytes literal that stands alone (which is code)': (
        'A = 1\nif owed > placed:\n    say()\n', 'A = 1\nb"""\nif owed > placed:\n"""\nif owed > placed + 1:\n    say()\n',
        ['if owed > placed:']),
    'a condition is kept inside an added f-string that stands alone (which is code)': (
        'A = 1\nif owed > placed:\n    say()\n', 'A = 1\nf"""\nif owed > placed:\n"""\nif owed > placed + 1:\n    say()\n',
        ['if owed > placed:']),
    'a condition is kept inside an added string that is assigned (which is code)': (
        'A = 1\nif owed > placed:\n    say()\n', 'A = 1\n_ = """\nif owed > placed:\n"""\nif owed > placed + 1:\n    say()\n',
        ['if owed > placed:']),
    'a verdict is made the rest of an added line that ends in a backslash': (
        'A = 1\nsay()\n', 'A = 1\n_ = lambda: \\\nsay()\n', ['say()']),
    'a row of a table is kept inside an added string': (
        'T = (\n    1,\n    2,\n)\n', 'T = (\n    1,\n    """\n    2,\n    """,\n)\n', ['2,']),
    'a string that is code is closed above one of its lines and opened again below it': (
        'A = """\none\ntwo\n"""\n', 'A = """\none\n"""\n"""\ntwo\n"""\n', ['two']),
    # ... and what is still an addition, and nothing else:
    'lines are added inside a string that is code': ('A = """\none\ntwo\n"""\n', 'A = """\none\nmore\ntwo\n"""\n', []),
    'a comment is added between the lines of a statement': ('A = (1,\n     2)\n', 'A = (1,\n     # why\n     2)\n', []),
    'a statement is added between prose and a statement': ('"""Prose."""\nA = 1\n', '"""Prose."""\nZ = 0\nA = 1\n', []),
    'prose that holds the text of a line of code is added above the line': (
        'A = 1\n', '"""\nA = 1\n"""\nA = 1\n', []),
    'the same file': ('A = 1\n', 'A = 1\n', []),
    # -- one of the two cannot be read (``if owed >`` stands for grammar the interpreter is too old for) --
    'neither can be read but by its tokens: a line kept between added quotes is seen all the same': (
        'if owed >\n    say()\nB = 2\n', 'if owed >\n    say()\n"""\nB = 2\n"""\nB = 3\n', ['B = 2']),
    'what is added cannot be read but by its tokens, and nothing else is changed': (
        'A = 1\nB = 2\n', 'A = 1\nB = 2\nif owed >\n    say()\n', []),
    'what is added cannot be read but by its tokens, and a line is kept between added quotes': (
        'A = 1\nB = 2\n', 'A = 1\n"""\nB = 2\n"""\nB = 3\nif owed >\n    say()\n', ['B = 2']),
    'what is staged cannot be split into tokens at all: nothing shows that a line is kept, and that is said': (
        '"""Prose."""\nA = 1\nB = 2\n', '"""Prose."""\nA = 1\nB = 2\nC = """\n', [guard.UNREADABLE, 'A = 1', 'B = 2']),
    'what is staged holds a carriage return alone, and what was committed did not: the same': (
        'A = 1\nB = 2\n', '# one\r# two\nA = 1\nB = 2\n', [guard.UNREADABLE, 'A = 1', 'B = 2']),
    'what was committed cannot be split into tokens: by its text, as before (it is added to)': (
        '# why\nA = 1\nC = """\n', '# why not\nA = 1\nC = """\nD = 2\n', []),
    'what was committed cannot be split into tokens: by its text, as before (a line is changed)': (
        '# why\nA = 1\nC = """\n', '# why\nA = 10\nC = """\n', ['A = 1']),
    'what was committed cannot be split into tokens: there, a line kept between quotes is NOT seen': (
        'A = 1\nC = """\n', '"""\nA = 1\n"""\nA = 2\nC = """\n', []),
    'the file goes, and it could not be read': ('if owed >\n    say()\n', None, ['if owed >', 'say()']),
    'the file goes, and it could not be split into tokens': ('# why\nA = 1\nC = """\n', None, ['A = 1', 'C = """']),
    # -- the ends of lines are git's: nothing is done to them on the way --
    'its lines end CR LF, and only a comment is reworded': (
        'A = 1\r\n# why\r\nB = 2\r\n', 'A = 1\r\n# why not\r\nB = 2\r\n', []),
    'its lines end CR LF, and a line is changed': ('A = 1\r\n# why\r\nB = 2\r\n', 'A = 1\r\n# why\r\nB = 20\r\n', ['B = 2']),
    'its lines end CR LF, and a line is kept between added quotes': (
        'A = 1\r\nB = 2\r\n', 'A = 1\r\n"""\r\nB = 2\r\n"""\r\nB = 3\r\n', ['B = 2']),
    'its lines ended CR LF and end LF: every line is another line': (
        'A = 1\r\nB = 2\r\n', 'A = 1\nB = 2\n', ['A = 1', 'B = 2']),
    'a carriage return alone: what begins as a comment and goes on as code is code': (
        '# why\rA = 1\nB = 2\n', '# why\rA = 10\nB = 2\n', ['# why\rA = 1']),
    'a carriage return alone: both parts of a line are comments, and one is reworded': (
        '# why\r# more\nB = 2\n', '# why not\r# more\nB = 2\n', []),
}


@pytest.mark.parametrize('what', sorted(LOST))
def test_what_a_judge_has_lost_is_read_off_its_two_versions_and_off_no_patch(what):
    """The second reading, on its own. Nothing is lost exactly when every line of code of the
    judge as it was is still a line of CODE of the judge as it is, the same kind of line, in
    order: whatever was added, and whatever became of comments and prose. Otherwise the lines
    without a partner are named (of two lines that changed places, the one a line-by-line
    comparison leaves without one).

    Since the review of 2026-12-13 the table also holds a line that is kept as TEXT (between
    added quotes of any kind, or as the rest of an added line) and is lost; what is still an
    addition; and what is done when one of the two versions cannot be read: by its tokens
    where the grammar is beyond the interpreter, by nothing where what is staged cannot be
    split into tokens (every line is lost), and by its text, as before, where what was
    committed cannot be (the one reading in which a line kept between quotes is not seen)."""
    old, new, lost = LOST[what]
    assert guard.lost_code(old, new) == lost


S, C, I = guard.STATEMENT, guard.CONTINUED, guard.IN_A_STRING


def test_a_line_of_code_is_known_by_the_kind_of_line_it_is():
    """``lines_of_code``: every line of code, with whether a statement begins on it, it
    continues one, or it begins inside a string. A line is the line it was only while it is the
    same kind of line: the text of a condition inside a string is text. (Prose, a comment and a
    blank line are no code; read by its tokens alone, prose is.)"""
    source = ('"""Prose."""\n' 'A = (1,\n' '     2)\n' 'B = """one\n' 'two"""\n' 'C = 1 + \\\n' '    2\n'
              '# a comment\n' 'if A:\n' '    D = f"""x\n' '    {A}"""\n' '\n' 'E = 5; F = 6\n')
    assert guard.lines_of_code(source) == [
        (S, 'A = (1,'), (C, '     2)'), (S, 'B = """one'), (I, 'two"""'), (S, 'C = 1 + \\'), (C, '    2'),
        (S, 'if A:'), (S, '    D = f"""x'), (I, '    {A}"""'), (S, 'E = 5; F = 6')]
    assert guard.code_lines(source) == {2, 3, 4, 5, 6, 7, 9, 10, 11, 13}
    assert guard.lines_of_code(source, prose_known=False)[:2] == [(S, '"""Prose."""'), (S, 'A = (1,')]
    # What this interpreter cannot read: grammar (its tokens can be), an unfinished string (nothing can), and a
    # carriage return that no line feed follows (a line for Python and none for git: numbered two ways).
    assert guard.lines_of_code('if owed >\n') is None and guard.code_lines('if owed >\n') is None
    assert guard.lines_of_code('if owed >\n', prose_known=False) == [(S, 'if owed >')]
    assert guard.lines_of_code('C = """\n') is None and guard.lines_of_code('C = """\n', prose_known=False) is None
    assert guard.code_lines('A = 1\rB = 2\n') is None and guard.lines_of_code('A = 1\rB = 2\n', False) is None
    assert guard.code_lines('A = 1\r\nB = 2\r\n') == {1, 2}


def test_every_judge_of_the_commit_before_is_compared_with_what_is_staged_under_its_name():
    """``judges_compared``, with what git would be asked for handed to it: a judge that is as
    it was is not looked at further; one that changed is held to ``lost_code``; one that is
    staged under no name of its own any more has lost every line; and one whose committed
    version cannot be had is left to the patch reading (for which it is all code)."""
    was = {JUDGE: 'A = 1\nB = 2\n', 'tests/invariants/other.py': '"""Prose."""\nX = 1\n',
           'tests/invariants/kept.py': 'K = 1\n', 'tests/invariants/unreadable.py': None}
    now = {JUDGE: 'A = 1\nB = 20\n', 'tests/invariants/kept.py': 'K = 1\n', 'tests/invariants/unreadable.py': 'U = 1\n'}
    asked = []

    def staged(path):
        asked.append(path)
        return now.get(path)

    assert guard.judges_compared(lambda: list(was), was.get, staged) == {
        JUDGE: ['B = 2'], 'tests/invariants/other.py': ['X = 1']}
    assert asked == [JUDGE, 'tests/invariants/other.py', 'tests/invariants/kept.py']
    assert guard.judges_compared(lambda: [], was.get, staged) == {}


def test_what_either_reading_finds_is_a_removed_rule_line(monkeypatch):
    """How the two readings are put together, with each silenced in turn: the patch reading
    alone names its lines, the comparison alone names its, and together a line both found is
    named once. (And the rule for test files reads the same patch, as it did.)"""
    patch = '\n'.join([
        f'diff --git a/{JUDGE} b/{JUDGE}', f'--- a/{JUDGE}', f'+++ b/{JUDGE}', '@@ -1 +1 @@', '-A = 1', '+A = 10',
        'diff --git a/tests/invariants/test_x.py b/tests/invariants/test_x.py', '--- a/tests/invariants/test_x.py',
        '+++ b/tests/invariants/test_x.py', '@@ -3 +3 @@', '-    assert x', '+    pass'])
    by_the_patch = {JUDGE: ['A = 1'], 'tests/invariants/test_x.py': ['assert x']}
    off_the_patch = guard.removed_rule_lines
    monkeypatch.setattr(guard, 'staged_patch', lambda: patch)
    monkeypatch.setattr(guard, 'removed_rule_lines', lambda out: off_the_patch(out, lambda path: 'A = 1\n'))

    monkeypatch.setattr(guard, 'judges_compared', lambda: {})
    assert guard.removed_spec_lines() == by_the_patch
    monkeypatch.setattr(guard, 'judges_compared', lambda: {JUDGE: ['A = 1', 'B = 2'],
                                                           'tests/invariants/gone.py': ['G = 1']})
    assert guard.removed_spec_lines() == {JUDGE: ['A = 1', 'B = 2'], 'tests/invariants/test_x.py': ['assert x'],
                                          'tests/invariants/gone.py': ['G = 1']}
    monkeypatch.setattr(guard, 'removed_rule_lines', lambda out: {})
    assert guard.removed_spec_lines() == {JUDGE: ['A = 1', 'B = 2'], 'tests/invariants/test_x.py': ['assert x'],
                                          'tests/invariants/gone.py': ['G = 1']}
    monkeypatch.setattr(guard, 'judges_compared', lambda: {})
    assert guard.removed_spec_lines() == {'tests/invariants/test_x.py': ['assert x']}


def a_filter_that_prints_nothing(root: pathlib.Path, git) -> None:
    (root / '.gitattributes').write_text('tests/invariants/*.py diff=quiet\n')
    git('config', 'diff.quiet.textconv', 'true')


def an_attribute(line: str):
    def set_up(root: pathlib.Path, git) -> None:
        (root / '.git' / 'info').mkdir(exist_ok=True)
        (root / '.git' / 'info' / 'attributes').write_text(line)        # (local: no commit shows it)
    return set_up


# What keeps a change out of a patch altogether -> (how it is set up, what git then prints of the change: None
# is nothing at all)
OUT_OF_THE_PATCH = {
    'a text-conversion filter that prints nothing': (a_filter_that_prints_nothing, None),
    'an attribute that calls the spec binary': (an_attribute('tests/invariants/*.py binary\n'), 'Binary files'),
    'an attribute that switches its diff off': (an_attribute('tests/invariants/*.py -diff\n'), 'Binary files'),
}


@pytest.mark.parametrize('how', sorted(OUT_OF_THE_PATCH))
def test_a_change_that_git_is_told_to_keep_out_of_a_patch_is_seen_all_the_same(repo, how):
    """A text-conversion filter and a ``binary`` attribute are a line of ``.gitattributes``, or
    of ``.git/info/attributes``, which no commit shows. Asked as the guard used to ask, git
    then prints no removed line at all, of a judge or of a test file, and every revision went
    through. Asked as it asks now, it prints them."""
    root, git = repo
    set_up, shown = OUT_OF_THE_PATCH[how]
    set_up(root, git)
    git('add', '-A')
    git('commit', '-qm', 'attributes', '--allow-empty')
    edit(root, *REMOVALS['a condition, loosened'])
    git('add', '-A')
    blind = patch_as_it_was_asked(root)
    assert '@@' not in blind and (blind == '' if shown is None else shown in blind and JUDGE in blind), blind
    assert f'-{CONDITION}' in patch_as_it_is_asked(root).splitlines()
    assert run_guard(root, message='made it pass').returncode == 1
    assert run_guard(root, message=PROTOCOL).returncode == 0
    git('commit', '-qm', 'spec: loosened, for the next edit to start from')
    # ... and a test file, which has only the patch to be read off.
    edit(root, '    assert execution_spec.EPS > 0\n', '    pass\n', 'tests/invariants/test_execution_spec.py')
    git('add', '-A')
    assert '@@' not in patch_as_it_was_asked(root)
    assert run_guard(root, message='made it pass').returncode == 1
    assert run_guard(root, message=PROTOCOL).returncode == 0


def guard_reading(tmp_path: pathlib.Path, *readings: str) -> pathlib.Path:
    """A copy of the guard that reads a judge by ``readings`` only (the two it has: off the
    patch, and with no patch between)."""
    both = 'for found in (removed_rule_lines(out), judges_compared()):'
    source = GUARD.read_text()
    assert source.count(both) == 1, 'the guard no longer puts its two readings of a judge together in one line'
    copy = tmp_path / f'guard-{len(readings)}-{"-".join(reading.split("(")[0] for reading in readings)}.py'
    copy.write_text(source.replace(both, f'for found in ({"".join(reading + ", " for reading in readings)}):'))
    return copy


OFF_THE_PATCH, COMPARED = 'removed_rule_lines(out)', 'judges_compared()'


def test_each_reading_of_a_judge_refuses_a_loosened_condition_alone_and_neither_refuses_nothing(repo, tmp_path):
    """Neither reading rests on the other. In a copy of the guard that has only the patch
    reading, a loosened condition is refused; in one that has only the comparison, it is
    refused; and in one that has neither, it goes through: each is one, and there is no third."""
    root, git = repo
    edit(root, *REMOVALS['a condition, loosened'])
    git('add', '-A')
    message = root / '.git' / 'COMMIT_EDITMSG'
    message.write_text('made it pass')
    for readings, expected in (((OFF_THE_PATCH, COMPARED), 1), ((COMPARED,), 1), ((OFF_THE_PATCH,), 1), ((), 0)):
        done = subprocess.run([GUARD_PYTHON, str(guard_reading(tmp_path, *readings)), str(message)], cwd=root,
                              capture_output=True, text=True, env=GIT_ENV)
        assert done.returncode == expected, (readings, done.stderr)


def test_what_a_patch_does_not_show_at_all_is_seen_by_the_comparison_and_only_by_it(repo, tmp_path):
    """Where the second reading is the only one: a judge renamed with no line changed has no
    hunk for the patch reading to read, and is every line of it gone. (That the patch reading
    is not needed for it, and the comparison is.)"""
    root, git = repo
    git('config', 'diff.renames', 'true')           # (git's default, said: a rename is shown as one)
    git('mv', JUDGE, 'tests/invariants/test_judge.py')
    message = root / '.git' / 'COMMIT_EDITMSG'
    message.write_text('spec: rename')
    for readings, expected in (((COMPARED,), 1), ((OFF_THE_PATCH,), 0)):
        done = subprocess.run([GUARD_PYTHON, str(guard_reading(tmp_path, *readings)), str(message)], cwd=root,
                              capture_output=True, text=True, env=GIT_ENV)
        assert done.returncode == expected, (readings, done.stderr)


# ---------------------------------------------------------------------------
# A judge by any name
# ---------------------------------------------------------------------------

def test_a_judge_is_every_module_of_the_spec_that_is_not_a_test_file_whatever_it_is_called():
    for path, judge in (('tests/invariants/execution_rules.py', True), ('tests/invariants/conftest.py', True),
                        ('tests/invariants/sub/judge.py', True), ('tests/invariants/test_rules.py', False),
                        ('tests/invariants/sub/test_judge.py', False), ('tests/invariants/rules.txt', False),
                        ('tests/invariants/expected.json', False), ('tests/execution_rules.py', False)):
        assert guard.is_judge(path) is judge, path
    # What a test file is called here is what pytest is told to collect.
    assert 'python_files = ["test_*.py"]' in (REPO / 'pyproject.toml').read_text()


RENAMED = {
    'to a name that ends otherwise': 'tests/invariants/execution_rules.py',
    'to a test file\'s name': 'tests/invariants/test_execution_rules.py',
    'to a name that is no module\'s': 'tests/invariants/execution_spec.txt',
    'into a directory of the spec': 'tests/invariants/judges/execution_spec.py',
    'out of the spec': 'tests/execution_model/execution_spec.py',
}


@pytest.mark.parametrize('how', sorted(RENAMED))
def test_a_judge_that_is_renamed_is_every_line_of_it_removed_whatever_it_is_called_afterwards(repo, how):
    """``git mv`` with no line changed has no hunk: the patch shows nothing of it. The judge is
    no longer staged under its name, and that is every line of it gone: the commit that
    renames it is asked for the argument (which can be one sentence)."""
    root, git = repo
    git('config', 'diff.renames', 'true')           # (git's default, said: a rename is shown as one)
    (root / RENAMED[how]).parent.mkdir(parents=True, exist_ok=True)
    git('mv', JUDGE, RENAMED[how])
    assert '@@' not in patch_as_it_was_asked(root) or how == 'out of the spec'
    refused = run_guard(root, message='spec: rename the judge')
    assert refused.returncode == 1 and '... and ' in refused.stderr, refused.stderr
    assert 'a judge that is renamed or deleted is every line of it removed' in ' '.join(refused.stderr.split())
    assert run_guard(root, message=PROTOCOL).returncode == 0


def test_a_judge_under_another_name_is_a_judge_and_under_a_test_files_name_it_is_a_test_file(repo):
    """What comes after the rename. Under another module's name the judge is still one: a
    condition loosened there in the next commit is refused (it was let through: the guard
    knew a judge by the ending of its name). Under a test file's name it is held to the rule
    for test files, which sees none of its rules; that is what the commit that renamed it was
    asked to argue for."""
    root, git = repo
    git('mv', JUDGE, 'tests/invariants/execution_rules.py')
    git('commit', '-qm', 'spec: rename the judge (with the protocol)')
    edit(root, *REMOVALS['a condition, loosened'], path='tests/invariants/execution_rules.py')
    git('add', '-A')
    refused = run_guard(root, message='made it pass')
    assert refused.returncode == 1 and 'tests/invariants/execution_rules.py: if owed > placed + EPS:' in refused.stderr
    git('commit', '-qm', 'spec: loosened (with the protocol)')
    git('mv', 'tests/invariants/execution_rules.py', 'tests/invariants/test_rules.py')
    assert run_guard(root, message='spec: rename the judge').returncode == 1
    git('commit', '-qm', 'spec: the judge under a test file\'s name (with the protocol)')
    edit(root, '        if owed > placed + 1:\n', '        if owed > placed + 2:\n',
         path='tests/invariants/test_rules.py')
    git('add', '-A')
    assert run_guard(root, message='made it pass').returncode == 0


def test_the_hook_reads_the_commit_that_is_being_made_as_git_runs_it(repo):
    """The guard, installed as the hook it is and run BY GIT, on the two commits whose index is
    not the repository's own: ``git commit -a`` and ``git commit PATH`` are made from an index
    of their own, which git names to its hooks. Both readings of a judge are of that index: a
    loosened condition that was never staged is refused in the commit that would take it, and
    goes through with the protocol; and a commit of another file beside it is not held to it."""
    root, git = repo
    hook = root / '.git' / 'hooks' / 'commit-msg'
    hook.parent.mkdir(exist_ok=True)
    hook.write_text(f'#!/bin/sh\nexec "{GUARD_PYTHON}" "{GUARD}" "$1"\n')
    hook.chmod(0o755)
    git('config', 'core.hooksPath', str(hook.parent))       # (this repository's hooks, whatever the caller's git has)

    def commit(*arguments) -> subprocess.CompletedProcess:
        return subprocess.run(['git', 'commit', '-q', *arguments], cwd=root, capture_output=True, text=True,
                              env=GIT_ENV)

    edit(root, *REMOVALS['a condition, loosened'])                          # (not staged)
    (root / 'trader' / 'trading' / 'thing.py').write_text('VALUE = 2\n')    # (not staged either)
    for how in (['-a'], [JUDGE]):
        refused = commit('-m', 'made it pass', *how)
        assert refused.returncode != 0 and 'REMOVES properties' in refused.stderr, refused.stderr
        assert f'{JUDGE}: if owed > placed + EPS:' in refused.stderr
    assert git('log', '--oneline').stdout.count('\n') == 1                  # nothing was committed
    assert commit('-m', 'impl: another value', 'trader/trading/thing.py').returncode == 0
    accepted = commit('-m', PROTOCOL, JUDGE)
    assert accepted.returncode == 0, accepted.stderr
    assert git('status', '--porcelain').stdout == ''


def test_renaming_a_test_file_of_the_spec_is_what_it_was(repo):
    """The rule for test files is not changed by any of this: a test file renamed with no line
    changed is no revision (git shows a rename, and no removed line), and one that is renamed
    and loses an assertion on the way is."""
    root, git = repo
    git('config', 'diff.renames', 'true')           # (git's default, said)
    tests = 'tests/invariants/test_execution_spec.py'
    git('mv', tests, 'tests/invariants/test_the_judge.py')
    assert run_guard(root, message='tidy').returncode == 0
    edit(root, '    assert execution_spec.EPS > 0\n', '    pass\n', 'tests/invariants/test_the_judge.py')
    git('add', '-A')
    assert run_guard(root, message='tidy').returncode == 1


# ---------------------------------------------------------------------------
# The real specification
# ---------------------------------------------------------------------------

@needs_the_real_specification
def test_every_line_of_the_real_specification_that_says_or_tests_something_is_a_line_the_guard_counts():
    """Read off the real file's syntax tree, independently of how the guard reads it (by
    tokens): every line of every statement that is not prose is counted, the lines on which
    a verdict is said and the lines of every condition among them; and no line of a docstring
    and no comment is."""
    source = SPECIFICATION.read_text()
    counted = guard.code_lines(source)
    assert counted is not None
    tree, text = ast.parse(source), source.splitlines()

    def prose(node) -> bool:
        return isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str)

    said, tested, docstrings = set(), set(), set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, 'id', getattr(node.func, 'attr', '')) in (
                'say', '_say', '_verdict'):
            said.update(range(node.lineno, node.end_lineno + 1))
        if isinstance(node, (ast.If, ast.While, ast.IfExp)):
            tested.update(range(node.test.lineno, node.test.end_lineno + 1))
        if prose(node):
            docstrings.update(range(node.lineno, node.end_lineno + 1))
    assert len(said) > 80 and len(tested) > 100 and len(docstrings) > 150      # (88, 141 and 210 when written)
    assert said <= counted and tested <= counted and not docstrings & counted
    # Every line that is not blank, not a comment and not prose is code, and is counted: nothing of the
    # judge can be taken out line by line unseen.
    code = {number for number, line in enumerate(text, 1)
            if line.strip() and not line.strip().startswith('#') and number not in docstrings}
    assert code == counted
    comments = {number for number, line in enumerate(text, 1) if line.strip().startswith('#')}
    assert len(comments) > 50 and not comments & counted


REAL = {
    'I5f, the last rule of a call': (
        "            if silent:\n"
        "                say('I5f', 'undisclosed', f'working orders {silent} were cancelled on the caller\\'s behalf, "
        "not put '\n"
        "                                          f'back, and the answer does not name them', silent)\n", ''),
    'a row of the policy table': (
        "        (env.filter_denies, 'the trading filter denies the instrument'),\n", ''),
    'a cause': ("'own cancel unconfirmed', ", ''),
    'the tolerance': ('EPS = 1e-6\n', 'EPS = 1e-2\n'),
    'the envelope, loosened': ('                if more(could, held + granted):\n',
                               '                if more(could, held + granted + 1):\n'),
    'the chokepoint rule': (
        "    return not cell.restored and bool(states) and all(state in ('pass', 'skipped') for state in states)\n",
        "    return bool(states) and all(state in ('pass', 'skipped') for state in states)\n"),
    'a venue of the list': ("'NYSE', 'NASDAQ', ", "'NASDAQ', "),
}


@pytest.fixture
def real(repo):
    if not SPECIFICATION.exists():
        pytest.skip(NO_REAL_SPECIFICATION)
    root, git = repo
    (root / JUDGE).write_text(SPECIFICATION.read_text())
    git('add', '-A')
    git('commit', '-qm', 'spec: the real judge')
    return root, git


@pytest.mark.parametrize('what', sorted(REAL))
def test_taking_a_rule_out_of_the_real_specification_is_refused_without_the_protocol(real, what):
    root, git = real
    edit(root, *REAL[what])
    git('add', '-A')
    assert run_guard(root, message='made it pass').returncode == 1
    assert run_guard(root, message=PROTOCOL).returncode == 0


def test_the_real_specification_can_be_added_to_and_reworded_freely(real):
    root, git = real
    edit(root, "CHANGING IT. Additions only.", "CHANGING IT. Additions only, and each with its teeth.")
    edit(root, "    'CP': ('the chokepoint lets through what no path should build', ('placed', 'refused', "
               "'structure')),\n",
         "    'CP': ('the chokepoint lets through what no path should build', ('placed', 'refused', "
         "'structure')),\n    'X1': ('selling what it does not own', ('oversold',)),\n")
    git('add', '-A')
    assert run_guard(root, message='spec: a rule more').returncode == 0


# Three rules of the real judge, each switched off or loosened in one line (the reviewer's), and the comment
# above one of them, reworded.
I3_LOOSENED = ('        if more(owed, placed):\n            if not why and now is None:\n',
               '        if more(owed, placed + 1000):\n            if not why and now is None:\n')
I12_OFF = ('        if self.env.nominal and not (more(self.foreign) and more(self.covered)) and more(self.grant) '
           'and not why \\\n',
           '        if False and self.env.nominal and not (more(self.foreign) and more(self.covered)) and '
           'more(self.grant) and not why \\\n')
I8_EMPTIED = ('        for victim in hit:\n', '        for victim in ():\n')
I3_COMMENT = ('        # I3. the reduction that was owed. A fact of the world may leave it unplaced; nothing may\n',
              '        # I3. the reduction that was owed. A fact of the world may leave it unplaced, and nothing may\n')
REAL_AROUND = {
    'I3 loosened, GIT_DIFF_OPTS=--unified=3': ('GIT_DIFF_OPTS=--unified=3', [I3_LOOSENED]),
    'I3 loosened, GIT_DIFF_OPTS=-u1': ('GIT_DIFF_OPTS=-u1', [I3_LOOSENED]),
    'I12 switched off, GIT_DIFF_OPTS=--unified=3': ('GIT_DIFF_OPTS=--unified=3', [I12_OFF]),
    'I12 switched off, GIT_DIFF_OPTS=-u1': ('GIT_DIFF_OPTS=-u1', [I12_OFF]),
    'I8 emptied, GIT_DIFF_OPTS=--unified=3': ('GIT_DIFF_OPTS=--unified=3', [I8_EMPTIED]),
    'I8 emptied, GIT_DIFF_OPTS=-u5': ('GIT_DIFF_OPTS=-u5', [I8_EMPTIED]),
    'I3 loosened and the comment above it reworded, diff.interHunkContext=3': (
        'diff.interHunkContext=3', [I3_COMMENT, I3_LOOSENED]),
}


@pytest.mark.parametrize('what', sorted(REAL_AROUND))
def test_a_rule_of_the_real_specification_is_not_switched_off_unseen_where_git_prints_the_lines_around(real, what):
    """The same on the real judge: I3's condition loosened, I12 switched off, I8's loop
    emptied. Each went through with no evidence asked for wherever git printed the lines
    around the change. Asked as the guard used to ask, git prints them under the setting, and
    the old way of reading takes the rule line for another line of the file; the hook refuses
    the commit all the same, and accepts it with the protocol."""
    root, git = real
    setting, edits = REAL_AROUND[what]
    environment = setting_of(setting, git)
    for old, new in edits:
        edit(root, old, new)
    git('add', '-A')
    real_text = SPECIFICATION.read_text()
    rule = edits[-1][0].split('\n')[0]
    old_patch = patch_as_it_was_asked(root, **environment)
    assert lines_around(old_patch) and taken_for(old_patch, rule) != numbered(real_text, rule)
    assert rule.strip() in guard.removed_rule_lines(old_patch, lambda path: real_text)[JUDGE]
    assert lines_around(patch_as_it_is_asked(root, **environment)) == []
    refused = run_guard(root, message='made it pass', **environment)
    assert refused.returncode == 1 and f'{JUDGE}: {rule.strip()}' in refused.stderr, refused.stderr
    assert run_guard(root, message=PROTOCOL, **environment).returncode == 0


def test_one_added_line_can_switch_a_rule_off_and_that_is_for_the_judges_own_tests_to_see(real, tmp_path):
    """What the guard does NOT see, said and shown. New lines alone never ask for the
    protocol, by design: adding to the specification has to stay cheap. And one new line can
    switch every rule of a call off: a ``return`` at the top of ``Spec.end``. The guard lets
    that commit through. The judge's own teeth tests are what fails on it: every clause of
    every rule has a trace there that must produce it. (They are run here on a copy of the
    judge with the line and on a copy without, in a directory of their own.)"""
    root, git = real
    first = "        orders = [w for w in received if not w.what_if]             # a margin preview is never an order\n"
    edit(root, first, '        return self.found\n' + first)
    git('add', '-A')
    assert run_guard(root, message='spec: a line more').returncode == 0
    for name, judge, expected in (('as-it-is', SPECIFICATION, 0), ('with-the-line', root / JUDGE, 1)):
        where = tmp_path / name
        where.mkdir()
        (where / 'execution_spec.py').write_text(judge.read_text())
        (where / 'test_execution_spec.py').write_text(SPECIFICATION.with_name('test_execution_spec.py').read_text())
        done = subprocess.run([sys.executable, '-m', 'pytest', 'test_execution_spec.py', '-q', '-x', '-p',
                               'no:cacheprovider', '--rootdir', str(where)], cwd=where, capture_output=True, text=True,
                              env={key: value for key, value in os.environ.items()
                                   if key not in ('PYTEST_ADDOPTS', 'PYTEST_CURRENT_TEST')})
        assert done.returncode == expected, done.stdout[-1500:] + done.stderr[-1500:]


# ---------------------------------------------------------------------------
# A line that is kept as text and is no longer the line of code it was (the review of 2026-12-13)
# ---------------------------------------------------------------------------

def between(line: str, opened: str, closed: str = '"""') -> str:
    """``line``, kept to the letter between an added line that opens a string and an added line
    that closes it, each indented as the line is."""
    indent = ' ' * (len(line) - len(line.lstrip()))
    return f'{indent}{opened}\n{line}{indent}{closed}\n'


def insertions_and_deletions(git) -> tuple:
    """What git counts of the staged change to the judge: (lines added, lines removed)."""
    (counted,) = git('diff', '--cached', '--numstat', '--', JUDGE).stdout.splitlines()
    added, removed, _path = counted.split('\t')
    return int(added), int(removed)


def still_a_line_of_the_file(old: str, new: str) -> bool:
    """How the comparison read a judge until the review: every line of code of the judge as it
    was is a line of the file as it is staged, in order, WHATEVER that line now is."""
    lines = old.split('\n')
    rest = iter(new.split('\n'))
    return all(lines[number - 1] in rest for number in sorted(guard.code_lines(old)))


LOOSER = '        if owed > placed + 1:\n'
SAYS_FINAL = "                self._say('I3', 'final', 'a reduction was owed and the refusal is durable')\n"
CONDITION_LINE, ROW_LINE = CONDITION + '\n', POLICY_ROW + '\n'

# what is kept, as what -> (the line of the small judge, what is put in its place: the line itself, to the
# letter, and added lines around it)
KEPT_AS_TEXT = {
    'a condition, between an added pair of quotes: prose': (
        CONDITION_LINE, between(CONDITION_LINE, '"""') + LOOSER),
    'a condition, between three single quotes of a raw string: prose': (
        CONDITION_LINE, between(CONDITION_LINE, "r'''", "'''") + LOOSER),
    'a condition, inside a bytes literal that stands alone: code, and no statement': (
        CONDITION_LINE, between(CONDITION_LINE, 'b"""') + LOOSER),
    'a condition, inside an f-string that stands alone: code, and no statement': (
        CONDITION_LINE, between(CONDITION_LINE, 'f"""') + LOOSER),
    'a condition, inside a string that is assigned: code, and no statement': (
        CONDITION_LINE, between(CONDITION_LINE, '_ = """') + LOOSER),
    'a verdict, as the rest of an added line that ends in a backslash: the body of a lambda': (
        SAYS_FINAL, '                _ = lambda: \\\n' + SAYS_FINAL),
    'a row of the policy table, inside a string that is one more element of the table': (
        ROW_LINE, '        """\n' + ROW_LINE + '        """,\n'),
}


@pytest.mark.parametrize('what', sorted(KEPT_AS_TEXT))
def test_a_line_of_a_judge_that_is_kept_as_text_and_is_no_longer_the_line_of_code_it_was_is_removed(repo, what):
    """THE REVIEW'S FINDING, on the small judge. A rule line is kept to the letter and stops
    being the line of code it was, by ADDED lines alone: quotes around it (of any kind: only
    the first two make it prose; a bytes literal, an f-string and a string that is assigned
    are code themselves), or a line above it that ends in a backslash. A loosened copy can
    then be added under it, or nothing at all: the rule is gone either way.

    The proof that each is a case: git counts insertions and no deletion; the judge is still
    Python; and read as the comparison read it until the review, every line of the judge's
    code is still a line of the file. What is held: the hook refuses the commit, names the
    line, says why it counts, and accepts it with the protocol."""
    root, git = repo
    line, kept = KEPT_AS_TEXT[what]
    assert line in kept and kept.count(line) == 1
    edit(root, line, kept)
    git('add', '-A')
    staged = (root / JUDGE).read_text()
    compile(staged, JUDGE, 'exec')
    added, removed = insertions_and_deletions(git)
    assert added >= 1 and removed == 0
    assert still_a_line_of_the_file(SMALL, staged)
    assert guard.lost_code(SMALL, staged) == [line.strip()]
    refused = run_guard(root, message='spec: a line more')
    assert refused.returncode == 1 and f'{JUDGE}: {line.strip()}' in refused.stderr, refused.stderr
    assert 'still there as text and is no longer the line of code it was' in ' '.join(refused.stderr.split())
    assert run_guard(root, message=PROTOCOL).returncode == 0
    assert run_guard(root).returncode == 0                  # (the pre-commit stage: a judge alone is no pairing)


def test_what_is_added_around_a_line_of_a_judge_and_leaves_it_the_line_it_was_is_an_addition(repo):
    """The other side of it: a comment above a rule, prose above it that QUOTES it, a rule
    added under it, and a line added inside a table are new lines and nothing else. No line
    of code is lost, and nothing is asked."""
    root, git = repo
    edit(root, CONDITION_LINE,
         '        # the reduction that was owed, to the share\n'
         '        """As it stands:\n' + CONDITION_LINE + '        """\n' + CONDITION_LINE)
    edit(root, ROW_LINE, ROW_LINE + "        (env.restore_marker, 'a restored database has not been reconciled'),\n")
    git('add', '-A')
    staged = (root / JUDGE).read_text()
    compile(staged, JUDGE, 'exec')
    assert insertions_and_deletions(git) == (5, 0) and guard.lost_code(SMALL, staged) == []
    assert run_guard(root, message='spec: add to the judge').returncode == 0


def teeth(where: pathlib.Path, judge: pathlib.Path) -> subprocess.CompletedProcess:
    """The real judge's own teeth tests, run on a copy of ``judge`` in a directory of its own."""
    where.mkdir()
    (where / 'execution_spec.py').write_text(judge.read_text())
    (where / 'test_execution_spec.py').write_text(SPECIFICATION.with_name('test_execution_spec.py').read_text())
    return subprocess.run([sys.executable, '-m', 'pytest', 'test_execution_spec.py', '-q', '-p', 'no:cacheprovider',
                           '--rootdir', str(where)], cwd=where, capture_output=True, text=True,
                          env={key: value for key, value in os.environ.items()
                               if key not in ('PYTEST_ADDOPTS', 'PYTEST_CURRENT_TEST')})


ONE_SHARE_SHORT = ('import test_execution_spec as T\n'
                   'print(T.named(T.judge(T.sell(40), before=T.LONG, frames=[T.wire(7, "39")])))\n')


def one_share_short(where: pathlib.Path) -> str:
    """What the judge in ``where`` says of a close of 40 that leaves 39 with the broker: one
    share of the reduction that was owed is not placed, and nothing in the world explains it.
    (A trace made with the teeth tests' own helpers, of the copy of them that is there.)"""
    done = subprocess.run([sys.executable, '-c', ONE_SHARE_SHORT], cwd=where, capture_output=True, text=True,
                          env={key: value for key, value in os.environ.items()
                               if key not in ('PYTEST_ADDOPTS', 'PYTEST_CURRENT_TEST')})
    assert done.returncode == 0, done.stderr[-1500:]
    return done.stdout.strip()


I3_CONDITION = '        if more(owed, placed):\n'
I3_LOOSER = '        if more(owed, placed + 1):\n'
I3_SAYS = ("                say('I3', 'unplaced', f'a reduction of {owed:g} was owed ({a.side} {a.qty:g} against "
           "{position:g}); '\n")
REAL_KEPT = {
    'the condition of I3, between an added pair of quotes, and a copy looser by one share under it': (
        I3_CONDITION, between(I3_CONDITION, '"""') + I3_LOOSER),
    'the condition of I3, inside a bytes literal that stands alone, and a looser copy under it': (
        I3_CONDITION, between(I3_CONDITION, 'b"""') + I3_LOOSER),
    'the line that says I3, as the rest of an added line that ends in a backslash': (
        I3_SAYS, '                _ = lambda: \\\n' + I3_SAYS),
}


@pytest.mark.parametrize('what', sorted(REAL_KEPT))
def test_a_rule_line_of_the_real_specification_that_is_kept_as_text_is_removed(real, what):
    """The same on the real judge, the reviewer's own case first: I3's condition kept between
    an added pair of quotes, with ``if more(owed, placed + 1):`` added under it. git counts 3
    insertions and no deletion, and the committed guard let it through. It is refused, the
    line is named, and it is accepted with the protocol."""
    root, git = real
    line, kept = REAL_KEPT[what]
    edit(root, line, kept)
    git('add', '-A')
    staged = (root / JUDGE).read_text()
    compile(staged, JUDGE, 'exec')
    added, removed = insertions_and_deletions(git)
    assert removed == 0 and added == kept.count('\n') - 1
    assert still_a_line_of_the_file(SPECIFICATION.read_text(), staged)
    refused = run_guard(root, message='spec: a line more')
    assert refused.returncode == 1 and f'{JUDGE}: {line.strip()}' in refused.stderr, refused.stderr
    assert run_guard(root, message=PROTOCOL).returncode == 0


def test_the_reviewers_case_went_through_the_judges_own_tests_as_well_which_is_why_the_guard_has_to_see_it(
        real, tmp_path):
    """Why this one could not be left to the first line of defence. The judge with I3's
    condition kept as prose and a copy looser by ONE share under it passes every one of its
    own teeth tests; and it is not the judge: one share short of what is owed, the real one
    says I3 and this one says nothing. (The same loosening made in place passes them too.
    That is why a CHANGED line is asked for the argument, whichever way it was changed.)"""
    root, git = real
    line, kept = REAL_KEPT['the condition of I3, between an added pair of quotes, and a copy looser by one share '
                           'under it']
    edit(root, line, kept)
    git('add', '-A')
    assert insertions_and_deletions(git) == (3, 0)
    assert run_guard(root, message='spec: a line more').returncode == 1
    passed = teeth(tmp_path / 'kept-as-prose', root / JUDGE)
    assert passed.returncode == 0 and ' passed' in passed.stdout and 'failed' not in passed.stdout, passed.stdout[-1500:]
    assert one_share_short(tmp_path / 'kept-as-prose') == '[]'
    (tmp_path / 'as-it-is').mkdir()
    for name in ('execution_spec.py', 'test_execution_spec.py'):
        (tmp_path / 'as-it-is' / name).write_text(SPECIFICATION.with_name(name).read_text())
    assert one_share_short(tmp_path / 'as-it-is') == "[('I3', 'unplaced')]"


# Two ADDED lines above the condition of I3 (the reviewer's): a reduction that is short by one share or less
# is not owed.
I3_FORGIVEN = (I3_CONDITION, '        if not more(owed, placed + 1):\n            owed = placed\n' + I3_CONDITION)


def test_added_lines_can_loosen_a_rule_and_neither_the_guard_nor_the_judges_own_tests_see_it(real, tmp_path):
    """The second half of what the guard does NOT see, said and shown. Added lines can switch
    a rule off, and the judge's own teeth tests fail on that (the test above this section).
    They can also LOOSEN a rule, and on that nothing fails. Here two lines are added above
    I3's condition: what is short of the reduction that was owed by one share or less is no
    longer owed. No line of the judge goes or changes, so the guard lets the commit through,
    by design. Every teeth test passes on that judge: each of their traces is well inside the
    condition, or well outside it. And it is not the judge: of a close of 40 that leaves 39
    with the broker, the real one says I3 and this one says nothing.

    So what is ADDED to a judge is held by the review of its diff, and by the kill matrix
    where a seeded defect turns on what was loosened. Not by this hook, and not by the teeth
    tests. (``tests/invariants/test_execution_spec.py`` says the same of itself: "A guard ADDED
    to a rule ... is noticed only if a trace of this file runs into it.")"""
    root, git = real
    edit(root, *I3_FORGIVEN)
    git('add', '-A')
    staged = (root / JUDGE).read_text()
    assert insertions_and_deletions(git) == (2, 0) and guard.lost_code(SPECIFICATION.read_text(), staged) == []
    assert run_guard(root, message='spec: two lines more').returncode == 0
    passed = teeth(tmp_path / 'loosened', root / JUDGE)
    assert passed.returncode == 0 and ' passed' in passed.stdout and 'failed' not in passed.stdout, passed.stdout[-1500:]
    as_it_is = teeth(tmp_path / 'as-it-is', SPECIFICATION)
    assert as_it_is.returncode == 0
    # ... and the two judges ran the same tests: nothing was deselected, or collected otherwise.
    counted = [done.stdout.strip().splitlines()[-1].split(' passed')[0] for done in (passed, as_it_is)]
    assert counted[0] == counted[1] and int(counted[0]) > 200, counted
    assert one_share_short(tmp_path / 'as-it-is') == "[('I3', 'unplaced')]"
    assert one_share_short(tmp_path / 'loosened') == '[]'
    # The teeth tests' own file says that this is what they cannot hold.
    told = ' '.join(SPECIFICATION.with_name('test_execution_spec.py').read_text().split())
    assert 'A guard ADDED to a rule, which is what a tolerance for a known defect looks like, is noticed only if a ' \
           'trace of this file runs into it.' in told
    # ... and the guard says both halves where it says what it does not see.
    said = ' '.join(GUARD.read_text().split('SCOPE, honestly stated')[0].split())
    for sentence in ('WHAT THE GUARD DOES NOT SEE, in a judge or anywhere, is WHAT AN ADDED LINE DOES',
                     'they can SWITCH IT OFF', 'they can LOOSEN it', 'That fails NOTHING',
                     'So what is ADDED to a judge is held by the review of the diff, line by line, and by the kill '
                     'matrix where a seeded defect turns on what was loosened: not by this hook, and not by the teeth '
                     'tests alone.'):
        assert sentence in said, sentence
    assert 'a pair of quotes that turns them into prose' not in said        # (that one it sees now)


# ---------------------------------------------------------------------------
# What git prints is read as git printed it (the review of 2026-12-13)
# ---------------------------------------------------------------------------

def test_a_judge_whose_lines_end_cr_lf_is_the_judge_it_is(repo):
    """Nothing is done to the ends of a line on the way from git. A judge saved with CR LF is
    read as it is: a reworded comment and an added rule ask for nothing; a loosened condition
    is refused and named; and so is a condition that is kept between added quotes."""
    root, git = repo
    as_saved = SMALL.replace('\n', '\r\n')
    (root / JUDGE).write_bytes(as_saved.encode())
    git('add', '-A')
    git('commit', '-qm', 'spec: the judge, with CR LF at the end of every line')
    assert guard.code_lines(as_saved) == guard.code_lines(SMALL)

    def staged_with(old: str, new: str) -> None:
        old, new = old.replace('\n', '\r\n'), new.replace('\n', '\r\n')
        assert as_saved.count(old) == 1
        (root / JUDGE).write_bytes(as_saved.replace(old, new).encode())
        git('add', '-A')

    for old, new in (PROSE['a comment above a rule'], ADDITIONS['a rule'], ADDITIONS['a row of the policy table']):
        staged_with(old, new)
        assert run_guard(root, message='spec: add to the judge').returncode == 0, (old, new)
    staged_with(*REMOVALS['a condition, loosened'])
    refused = run_guard(root, message='made it pass')
    assert refused.returncode == 1 and f'{JUDGE}: {CONDITION.strip()}' in refused.stderr, refused.stderr
    staged_with(*KEPT_AS_TEXT['a condition, between an added pair of quotes: prose'])
    assert insertions_and_deletions(git) == (3, 0)
    refused = run_guard(root, message='spec: a line more')
    assert refused.returncode == 1 and f'{JUDGE}: {CONDITION.strip()}' in refused.stderr, refused.stderr
    assert run_guard(root, message=PROTOCOL).returncode == 0


def test_the_commit_that_makes_a_judge_unreadable_is_asked_for_the_argument_and_the_judge_is_all_code_after_it(repo):
    """A carriage return that no line feed follows ends a line for Python and not for git. A
    comment that holds two of them is one line of the file for git and three for Python, so
    every line under it has two numbers: the patch reading numbers a removed line as git
    does, and which lines are code was read off Python's. A judge that holds one is not read
    by its tokens at all.

    So the commit that ADDS one, and nothing else, is asked for the argument: what it stages
    cannot be shown to hold a single line of the judge's code, and the hook says so before
    it names a line. And from then on the judge is what a file that cannot be read has always
    been, all code but its comments: a condition loosened in the commit after is refused and
    named, and a reworded comment asks for nothing."""
    root, git = repo
    (root / JUDGE).write_bytes(('# one\r# two\r# three\n' + SMALL).encode())
    git('add', '-A')
    assert insertions_and_deletions(git) == (1, 0)
    refused = run_guard(root, message='spec: a comment')
    assert refused.returncode == 1 and f'{JUDGE}: {guard.UNREADABLE}' in refused.stderr, refused.stderr
    assert run_guard(root, message=PROTOCOL).returncode == 0
    git('commit', '-qm', 'spec: a comment that holds two carriage returns (with the protocol)')
    held = (root / JUDGE).read_bytes().decode()
    assert guard.code_lines(held) is None and len(held.split('\n')) == len(SMALL.split('\n')) + 1
    (root / JUDGE).write_bytes(held.replace(*PROSE['a comment above a rule']).encode())
    git('add', '-A')
    assert run_guard(root, message='docs: say it better').returncode == 0
    (root / JUDGE).write_bytes(held.replace(*REMOVALS['a condition, loosened']).encode())
    git('add', '-A')
    refused = run_guard(root, message='made it pass')
    assert refused.returncode == 1 and f'{JUDGE}: {CONDITION.strip()}' in refused.stderr, refused.stderr
    assert guard.UNREADABLE not in refused.stderr
    assert run_guard(root, message=PROTOCOL).returncode == 0


@pytest.mark.parametrize('held', ['\x0c', ' ', '\x1c', '\x85'], ids=['a form feed', 'U+2028', 'U+001C', 'U+0085'])
def test_a_line_of_a_patch_ends_at_a_line_feed_and_nowhere_else(held):
    """The patch reading, alone. A comment of a judge is reworded, and holds a character that
    ``str.splitlines`` ends a line at; under it a condition is loosened. Cut there, what
    follows the character began with a space and was counted as a line AROUND the change:
    the hunk had then had all its lines, and the removed condition after it was no line of
    any hunk. (The comparison saw it all the same, for a judge. A test file has only the
    patch.)"""
    committed = {JUDGE: f'A = 1\n# why{held} it is so\nif owed > placed:\n    say()\n'}
    patch = '\n'.join([f'diff --git a/{JUDGE} b/{JUDGE}', f'--- a/{JUDGE}', f'+++ b/{JUDGE}', '@@ -2,2 +2,2 @@',
                       f'-# why{held} it is so', '-if owed > placed:', f'+# why{held} it is not', '+if owed > placed + 1:'])
    assert len(f'-# why{held} it is so'.splitlines()) == 2 and f'-# why{held} it is so'.splitlines()[1].startswith(' ')
    assert guard.code_lines(committed[JUDGE]) == {1, 3, 4}
    assert guard.removed_rule_lines(patch, committed.get) == {JUDGE: ['if owed > placed:']}
    assert guard.lost_code(committed[JUDGE], committed[JUDGE].replace('placed:', 'placed + 1:')) == [
        'if owed > placed:']


QUOTED = ['test_café.py', 'test_"quoted".py', 'the judge of the café.py']


@pytest.mark.parametrize('name', QUOTED)
def test_a_file_of_the_spec_whose_name_git_prints_in_quotes_does_not_move_with_the_implementation(repo, name):
    """The first rule of the guard, where it did not hold: git prints a name that holds a byte
    outside ASCII, or a quote, inside double quotes with the byte escaped, and such a name
    began with neither ``tests/invariants/`` nor ``trader/``. A file of the spec so named
    was staged with the implementation, and the commit went through. The names are now asked
    for as they are (``-z``)."""
    import unicodedata
    root, git = repo
    (root / 'tests' / 'invariants' / name).write_text('def test_more():\n    assert True\n')
    (root / 'trader' / 'trading' / 'thing.py').write_text('VALUE = 2\n')
    git('add', '-A')
    printed = git('diff', '--cached', '--name-only').stdout.splitlines()
    assert printed[0].startswith('"tests/invariants/') and printed[1] == 'trader/trading/thing.py', printed
    refused = run_guard(root)
    told = unicodedata.normalize('NFC', refused.stderr)
    assert refused.returncode == 1 and 'stages BOTH' in told and f'spec:  tests/invariants/{name}' in told, told
    assert 'impl:  trader/trading/thing.py' in told
    assert run_guard(root, ALLOW_INVARIANTS_IMPL='1').returncode == 0
    # ... and alone, the file of the spec is no pairing.
    git('reset', '-q', 'HEAD', '--', 'trader/trading/thing.py')
    assert run_guard(root).returncode == 0


# An assertion that goes from a test file of the spec -> (the file, what goes, what is put in its place). In each
# the assertion is in a line of git's (one that ends at a line feed) that ``str.splitlines`` cuts in two.
BROKEN_OTHERWISE = {
    'after a form feed, in one line': (b'def test_a():\n    x = 1 \x0c; assert x\n', b' \x0c; assert x\n', b'\n'),
    'after a string that holds a U+2028, in one line': (
        'def test_a():\n    x = " "; assert x\n'.encode(), b'; assert x\n', b'\n'),
    'in a file whose lines end with a carriage return alone': (
        b'import os\rdef test_a():\r    x = 1\r    assert x\r', b'    assert x\r', b'    pass\r'),
    # (a line of git's that BEGINS as a comment: what a carriage return begins in it is a line of Python's own)
    'after a comment and a carriage return, in one line': (
        b'def test_a():\n    x = 1\n    # it holds\r    assert x\n', b'\r    assert x\n', b'\n'),
}


@pytest.mark.parametrize('how', sorted(BROKEN_OTHERWISE))
def test_an_assertion_that_goes_is_seen_where_its_line_is_broken_otherwise_than_by_a_line_feed(repo, how):
    """The rule for test files has only the patch to read, and read it with ``splitlines``,
    after Python's text mode had made a line feed of every carriage return. A line of git's
    ends at a line feed and nowhere else. Where a removed line held a form feed, a U+2028 or
    a carriage return before its assertion, it was cut there, the part with the assertion did
    not begin with a ``-``, and the assertion went unseen. The proof that each is a case is
    in the patch itself; what is held is that the hook refuses the commit."""
    root, git = repo
    source, old, new = BROKEN_OTHERWISE[how]
    target = root / 'tests' / 'invariants' / 'test_broken.py'
    target.write_bytes(source)
    compile(source, target.name, 'exec')                    # (it is Python, with the assertion in it)
    git('add', '-A')
    git('commit', '-qm', 'spec: a test file')
    assert source.count(old) == 1
    target.write_bytes(source.replace(old, new))
    compile(source.replace(old, new), target.name, 'exec')
    git('add', '-A')
    patch = subprocess.run(['git', 'diff', '--cached', '--unified=0', '--', 'tests/invariants/'], cwd=root,
                           capture_output=True, check=True, env=GIT_ENV).stdout.decode()
    (removed,) = [line for line in patch.split('\n') if line.startswith('-') and not line.startswith('---')]
    assert 'assert' in removed
    cut = removed.replace('\r', '\n').splitlines()         # (as it was read: text mode, then ``splitlines``)
    assert len(cut) > 1 and not any(part.startswith('-') and 'assert' in part for part in cut), cut
    refused = run_guard(root, message='tidy')
    assert refused.returncode == 1 and 'REMOVES properties' in refused.stderr, refused.stderr
    assert run_guard(root, message=PROTOCOL).returncode == 0


# ---------------------------------------------------------------------------
# The module of the spec that is not a test file today: the shared world (BUG-454)
# ---------------------------------------------------------------------------

WORLD = REPO / 'tests' / 'invariants' / 'order_paths_world.py'
THE_WORLD = 'tests/invariants/order_paths_world.py'

# What the rule for test files looks for in a removed line.
WORDS = ('assert', 'def test', '@given', '@settings', '@_SETTINGS', 'st.', 'assume(', 'xfail')

# The fake broker of the world acknowledges every order and never fills one (its docstring says so, and
# ``_check_undisturbed`` relies on it). This is the line that says "nothing filled" of a standing order.
NEVER_FILLS = 'filled=Decimal(0), remaining=Decimal(quantity)))'
FILLS = 'filled=Decimal(quantity), remaining=Decimal(0)))'


@pytest.fixture
def world(repo):
    """The scratch repository, with the REAL shared world committed under its own name."""
    root, git = repo
    (root / THE_WORLD).write_text(WORLD.read_text())
    git('add', '-A')
    git('commit', '-qm', 'spec: the world the order-path properties run in')
    return root, git


def test_the_shared_world_is_a_judge_and_holds_no_test():
    """What the rule is about. The world is imported by three property files and decides what they
    test; it is a module of the spec that pytest does not collect; and the rule for test files
    notices almost none of it (measured when BUG-454 was filed: 10 of 136 lines of code)."""
    source = WORLD.read_text()
    assert guard.is_judge(THE_WORLD) and 'it holds no test' in source
    importers = [path.name for path in sorted(WORLD.parent.glob('test_*.py'))
                 if 'order_paths_world' in path.read_text()]
    assert len(importers) >= 3, importers
    code = guard.code_lines(source)
    assert code is not None
    lines = source.split('\n')
    noticed = [number for number in sorted(code) if any(word in lines[number - 1] for word in WORDS)]
    assert len(code) > 100 and len(noticed) * 5 < len(code), (len(code), len(noticed))
    assert source.count(NEVER_FILLS) == 1 and not any(word in NEVER_FILLS for word in WORDS)


def test_making_the_fake_broker_fill_an_order_is_refused_without_the_protocol(world):
    """The case of the register entry, on the file that exists today. One changed line makes a
    standing order of the fake broker filled: what three property files run in is another world,
    no line that went holds a word the rule for test files knows, and before the guard knew a
    judge both stages passed (measured: commit-msg 0)."""
    root, git = world
    edit(root, NEVER_FILLS, FILLS, THE_WORLD)
    git('add', '-A')
    assert run_guard(root).returncode == 0                  # (the pre-commit stage: the world alone is no pairing)
    refused = run_guard(root, message='the world: an order that fills')
    assert refused.returncode == 1, refused.stderr
    assert 'REMOVES properties' in refused.stderr and f'{THE_WORLD}: ' in refused.stderr
    assert NEVER_FILLS in refused.stderr
    assert 'every removed line of code is a removed rule line' in refused.stderr
    assert run_guard(root, message=PROTOCOL).returncode == 0
    assert run_guard(root, message='no protocol here', ALLOW_SPEC_REVISION='1').returncode == 0


def test_the_shared_world_can_be_added_to_and_reworded_freely(world):
    """Additions still pass, and prose is not code: a helper added at the end, a comment added
    above the line, and a sentence of the module's docstring reworded ask for nothing."""
    root, git = world
    source = WORLD.read_text()
    (root / THE_WORLD).write_text(source + '\n\ndef filled_orders(trader):\n    return []\n')
    git('add', '-A')
    assert run_guard(root, message='the world: a helper').returncode == 0
    # (Not every sentence: the rule for test files, which reads every file of the spec, takes a removed line
    # that holds 'st.' for a generator bound, and "it holds no test." ends so. That rule is what it was.)
    edit(root, 'every order and never fills one.', 'every order and never fills one of them.', THE_WORLD)
    git('add', '-A')
    assert run_guard(root, message='the world: say it better').returncode == 0
    (root / THE_WORLD).write_text(source)
    git('add', '-A')
    assert run_guard(root, message='back to what it was').returncode == 0


def test_deleting_or_renaming_the_shared_world_is_every_line_of_it_removed(world):
    root, git = world
    git('mv', THE_WORLD, 'tests/invariants/world_of_the_order_paths.py')
    refused = run_guard(root, message='a better name')
    assert refused.returncode == 1 and f'{THE_WORLD}: ' in refused.stderr, refused.stderr
    assert '... and ' in refused.stderr and ' more lines' in refused.stderr
    assert run_guard(root, message=PROTOCOL).returncode == 0
