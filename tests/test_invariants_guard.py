"""The spec-protection guard must actually refuse the things it claims to.

The guard had no tests, which is the failure this repo keeps rediscovering: a
control that has never been observed refusing anything is indistinguishable
from one that cannot. It has two jobs.

1. Spec and implementation may not move in one commit, so weakening a property
   cannot hide inside an implementation diff.
2. A commit that REMOVES spec lines is a REVISION, and must carry the
   four-point protocol from tests/invariants/README.md in its message.

Job 2 exists because job 1 is only mechanical. It stops an agent editing both
in one commit; it does not stop an agent talking a human into a bad revision
across two. The protocol makes the human's part reviewable in seconds by
forcing the agent to state, in one sentence, what is now allowed that was not.

These tests drive the guard against real git repositories rather than mocks,
because what the guard reads is git's own staged diff, and a mock of that would
be a mock of the thing under test.

And git is run here under NO configuration but the scratch repository's own
(``GIT_ENV``), for the fixture's commands and for the guard alike. These tests
used to run git under the caller's: on a machine whose git always colours, or
shows a diff through another program, they would have failed for a reason no
case names, and on every other machine nothing asked what the guard does there
(BUG-453). ``TestGitIsReadTheSameOnEveryMachine`` makes each such setting so,
in the scratch repository, and holds the guard to the same answer.
"""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys

import pytest

REPO = pathlib.Path(__file__).resolve().parent.parent
GUARD = REPO / 'scripts' / 'invariants_guard.py'

# git, as these tests run it and as the guard they start runs it: under no
# configuration but the repository's own (the caller's color.ui, diff.external
# or commit.gpgsign would decide a test), and with nothing of what a hook's
# environment says about which repository and which index a command is of
# (these tests may themselves be run from a hook).
GIT_ENV = {key: value for key, value in os.environ.items()
           if not key.startswith('GIT_')}
GIT_ENV.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM='1')


@pytest.fixture
def repo(tmp_path):
    """A throwaway git repo shaped like MMR, with one spec file committed.

    The guard runs as a SUBPROCESS with cwd set here, never imported into this
    interpreter. That is how pre-commit invokes it, and it keeps the fake
    ``trader/`` directory below out of this process's import path: with the
    working directory changed, ``import trader.anything`` would resolve to the
    stub as a namespace package and poison every later test in the session.
    """
    def git(*args):
        return subprocess.run(['git', *args], cwd=tmp_path, capture_output=True,
                              text=True, check=True, env=GIT_ENV)

    git('init', '-q')
    git('config', 'user.email', 't@example.com')
    git('config', 'user.name', 'test')
    spec_dir = tmp_path / 'tests' / 'invariants'
    spec_dir.mkdir(parents=True)
    (spec_dir / 'test_thing.py').write_text(
        '# a rationale comment\n'
        'def test_a_property():\n'
        '    assert 1 + 1 == 2\n'
        '    assert 2 + 2 == 4\n'
    )
    impl_dir = tmp_path / 'trader' / 'trading'
    impl_dir.mkdir(parents=True)
    (impl_dir / 'thing.py').write_text('VALUE = 1\n')
    git('add', '-A')
    git('commit', '-qm', 'initial')
    return tmp_path, git


def guard_run(root: pathlib.Path, message: str | None = None,
              **env_overrides) -> subprocess.CompletedProcess:
    """Run the guard the way git does, and hand back how it ended and what it
    said.

    No message => the pre-commit stage, which checks staged files only. A
    message => the commit-msg stage, where git hands the hook the real message
    file as argv[1]. That split is not cosmetic: git writes COMMIT_EDITMSG
    AFTER pre-commit hooks run, so a message check at pre-commit reads a stale
    message from the previous commit. The guard did exactly that on its first
    real use and rejected a compliant one.
    """
    env = {k: v for k, v in GIT_ENV.items()
           if k not in ('ALLOW_INVARIANTS_IMPL', 'ALLOW_SPEC_REVISION')}
    env.update(env_overrides)
    argv = [sys.executable, str(GUARD)]
    if message is not None:
        msg_file = root / '.git' / 'COMMIT_EDITMSG'
        msg_file.write_text(message)
        argv.append(str(msg_file))
    return subprocess.run(argv, cwd=root, capture_output=True, text=True,
                          env=env)


def run_guard(root: pathlib.Path, message: str | None = None,
              **env_overrides) -> int:
    """How the guard ended (see ``guard_run``)."""
    return guard_run(root, message, **env_overrides).returncode


def _set_message(root: pathlib.Path, text: str) -> None:
    (root / '.git' / 'COMMIT_EDITMSG').write_text(text)


def _spec(root: pathlib.Path) -> pathlib.Path:
    return root / 'tests' / 'invariants' / 'test_thing.py'


class TestSpecAndImplementationCannotMoveTogether:
    def test_both_staged_is_refused(self, repo):
        root, git = repo
        _spec(root).write_text(_spec(root).read_text() + '\n# touched\n')
        (root / 'trader' / 'trading' / 'thing.py').write_text('VALUE = 2\n')
        git('add', '-A')
        _set_message(root, 'change both')
        assert run_guard(root) == 1

    def test_implementation_alone_is_fine(self, repo):
        root, git = repo
        (root / 'trader' / 'trading' / 'thing.py').write_text('VALUE = 2\n')
        git('add', '-A')
        _set_message(root, 'impl only')
        assert run_guard(root) == 0

    def test_deleting_a_spec_file_is_seen(self, repo):
        """The most direct way to weaken the spec is to remove it. A name-only
        filter that omits D made that the one move the guard could not see."""
        root, git = repo
        git('rm', '-q', 'tests/invariants/test_thing.py')
        (root / 'trader' / 'trading' / 'thing.py').write_text('VALUE = 2\n')
        git('add', '-A')
        _set_message(root, 'remove the spec and change the code')
        assert run_guard(root) == 1


class TestRemovingAPropertyRequiresEvidence:
    """Job 2. A revision must argue for itself, in the commit message, where
    the argument survives beside the change it justifies."""

    def _weaken(self, root, git):
        _spec(root).write_text(
            '# a rationale comment\n'
            'def test_a_property():\n'
            '    assert 1 + 1 == 2\n'          # second assertion deleted
        )
        git('add', '-A')

    _FULL = ('spec: revise the thing\n\n'
             'Counterexample: held=1, qty=2\n'
             'Falsification: run scripts/x.py; it prints False\n'
             'Still caught: everything the old form caught\n'
             'Newly allowed: one ULP of rounding, nothing material\n')

    def test_a_removal_without_the_protocol_is_refused(self, repo):
        root, git = repo
        self._weaken(root, git)
        assert run_guard(root, message='made it pass') == 1

    def test_a_removal_with_all_four_points_is_allowed(self, repo):
        root, git = repo
        self._weaken(root, git)
        assert run_guard(root, message=self._FULL) == 0

    @pytest.mark.parametrize('missing', [
        'Counterexample:', 'Falsification:', 'Still caught:', 'Newly allowed:'])
    def test_every_point_is_load_bearing(self, repo, missing):
        """Three out of four is not the protocol. Each point is checked, so a
        revision cannot pass by supplying the easy ones."""
        root, git = repo
        self._weaken(root, git)
        assert run_guard(root, message=self._FULL.replace(missing, 'Removed:')) == 1

    def test_adding_properties_is_never_blocked(self, repo):
        """Additions must stay frictionless. A guard that taxes adding a
        property discourages exactly the behaviour it exists to encourage."""
        root, git = repo
        _spec(root).write_text(
            _spec(root).read_text()
            + '\n\ndef test_another_property():\n    assert True\n')
        git('add', '-A')
        assert run_guard(root, message='spec: add a property') == 0

    def test_rewording_a_comment_is_not_a_revision(self, repo):
        """Rationale prose is not a property. Counting comment edits as
        revisions would train people to paste the protocol without meaning
        it."""
        root, git = repo
        _spec(root).write_text(
            '# a clearer rationale comment\n'
            'def test_a_property():\n'
            '    assert 1 + 1 == 2\n'
            '    assert 2 + 2 == 4\n'
        )
        git('add', '-A')
        assert run_guard(root, message='docs: reword a comment') == 0

    def test_narrowing_a_generator_counts_as_a_revision(self, repo):
        """Weakening is not only deleting an assert. Shrinking the input range
        a property runs over removes the region where it would have failed."""
        root, git = repo
        _spec(root).write_text(
            'from hypothesis import given, strategies as st\n\n'
            '@given(x=st.integers(min_value=-100, max_value=100))\n'
            'def test_a_property(x):\n'
            '    assert isinstance(x, int)\n'
        )
        git('add', '-A')
        git('commit', '-qm', 'spec: property with a wide generator')
        _spec(root).write_text(
            'from hypothesis import given, strategies as st\n\n'
            '@given(x=st.integers(min_value=0, max_value=1))\n'
            'def test_a_property(x):\n'
            '    assert isinstance(x, int)\n'
        )
        git('add', '-A')
        assert run_guard(root, message='spec: narrow the range') == 1

    def test_the_override_still_works(self, repo):
        """Documented escape hatch. It is review hygiene, not a security
        control, and pretending otherwise would be the dishonest kind of
        gate."""
        root, git = repo
        self._weaken(root, git)
        assert run_guard(root, message='no protocol here',
                         ALLOW_SPEC_REVISION='1') == 0


class TestTheStageSplitIsLoadBearing:
    """The protocol check MUST run at commit-msg, not pre-commit.

    git writes COMMIT_EDITMSG after pre-commit hooks run, so a pre-commit check
    of the message reads whatever the PREVIOUS commit left there. The guard
    shipped that way and rejected the first compliant message it ever saw,
    because it was reading a stale file from an earlier test run. A guard that
    refuses correct input is worse than no guard: it teaches people to reach
    for the override.
    """

    def test_the_pre_commit_stage_ignores_the_message_entirely(self, repo):
        """No argument means pre-commit. It must judge staged files only, and
        must not consult any message file, however tempting one on disk is."""
        root, git = repo
        _spec(root).write_text(
            '# a rationale comment\n'
            'def test_a_property():\n'
            '    assert 1 + 1 == 2\n'
        )
        git('add', '-A')
        # A stale message with no protocol markers sits on disk.
        (root / '.git' / 'COMMIT_EDITMSG').write_text('something unrelated')
        assert run_guard(root) == 0, (
            'the pre-commit stage read a message it cannot legitimately see')

    def test_the_commit_msg_stage_reads_the_file_git_hands_it(self, repo):
        """Not a fixed path. git passes the message file as argv[1], and during
        a merge or a rebase that is not COMMIT_EDITMSG."""
        root, git = repo
        self_weaken = (
            '# a rationale comment\n'
            'def test_a_property():\n'
            '    assert 1 + 1 == 2\n'
        )
        _spec(root).write_text(self_weaken)
        git('add', '-A')
        elsewhere = root / '.git' / 'MERGE_MSG'
        elsewhere.write_text(
            'spec: revise\n\nCounterexample: x\nFalsification: y\n'
            'Still caught: z\nNewly allowed: w\n')
        (root / '.git' / 'COMMIT_EDITMSG').write_text('no markers here at all')
        env = {k: v for k, v in GIT_ENV.items()
               if k not in ('ALLOW_INVARIANTS_IMPL', 'ALLOW_SPEC_REVISION')}
        rc = subprocess.run(
            [sys.executable, str(GUARD), str(elsewhere)],
            cwd=root, capture_output=True, text=True, env=env).returncode
        assert rc == 0, 'the guard ignored the message file git gave it'


_FULL = TestRemovingAPropertyRequiresEvidence._FULL
_REMOVED = 'tests/invariants/test_thing.py: assert 2 + 2 == 4'


def _weaken(root, git):
    """The existing "a removed assertion needs the protocol" case."""
    _spec(root).write_text(
        '# a rationale comment\n'
        'def test_a_property():\n'
        '    assert 1 + 1 == 2\n'
    )
    git('add', '-A')


def _attribute(line):
    """A setting that is a line of ``.git/info/attributes`` (never staged)."""
    def make(root, git):
        info = root / '.git' / 'info'
        info.mkdir(exist_ok=True)
        (info / 'attributes').write_text(line + '\n')
        return {}
    return make


def _configured(*settings, attribute=None, **environment):
    """A setting of the repository's git configuration (``name=value``), with
    the variables of the environment the guard is to be run under."""
    def make(root, git):
        for setting in settings:
            git('config', *setting.split('=', 1))
        if attribute:
            _attribute(attribute)(root, git)
        return dict(environment)
    return make


# What a caller's git can be set to print instead of the patch the guard read:
# name -> how it is made so in the scratch repository. ``true`` is the program
# that prints nothing: as an external diff tool it shows no change at all, and
# as a text-conversion filter it makes both versions of a file empty.
GIT_SETTINGS = {
    'no setting at all (the control: refused before and after)': _configured(),
    'color.ui=always': _configured('color.ui=always'),
    'color.diff=always': _configured('color.diff=always'),
    'diff.noprefix': _configured('diff.noprefix=true'),
    'diff.mnemonicPrefix': _configured('diff.mnemonicPrefix=true'),
    'an external diff tool (diff.external)': _configured('diff.external=true'),
    'an external diff tool (GIT_EXTERNAL_DIFF)': _configured(
        GIT_EXTERNAL_DIFF='true'),
    'a text-conversion filter': _configured(
        'diff.quiet.textconv=true', attribute='*.py diff=quiet'),
    'the file is declared binary': _attribute('*.py binary'),
}


class TestGitIsReadTheSameOnEveryMachine:
    """BUG-453. The guard decided by reading the text git prints for people:
    ``git diff --cached --unified=0``, a removed line being one that begins
    with ``-`` under a ``+++ b/`` header. Measured on the tree before the
    repair, in a scratch repository: an assertion removed with no protocol in
    the message is refused (1) under an empty configuration and ACCEPTED (0)
    once ``color.ui=always`` is set (an escape code stands before every ``-``),
    or a diff tool or a text-conversion filter prints something else, or the
    file is declared binary. One setting, and the rule was off without a sign.
    """

    @pytest.mark.parametrize('setting', sorted(GIT_SETTINGS))
    def test_a_removed_assertion_needs_the_protocol_whatever_git_is_set_to_print(
            self, repo, setting):
        root, git = repo
        environment = GIT_SETTINGS[setting](root, git)
        _weaken(root, git)
        refused = guard_run(root, message='made it pass', **environment)
        assert refused.returncode == 1, refused.stderr
        # ... and it is said WHOSE line went: read by other prefixes than a/
        # and b/, the removed line was a line of no file.
        assert _REMOVED in refused.stderr, refused.stderr
        assert run_guard(root, message=_FULL, **environment) == 0

    @pytest.mark.parametrize('setting', sorted(GIT_SETTINGS))
    def test_an_addition_is_an_addition_whatever_git_is_set_to_print(
            self, repo, setting):
        """The other direction: read in a fixed form, nothing is seen that is
        not there."""
        root, git = repo
        environment = GIT_SETTINGS[setting](root, git)
        _spec(root).write_text(
            _spec(root).read_text()
            + '\n\ndef test_another_property():\n    assert True\n')
        git('add', '-A')
        assert run_guard(root, message='spec: add a property',
                         **environment) == 0


# A property file's name -> whether git prints it in quotes (with the bytes
# outside ASCII, the quote or the backslash escaped). The first is the ordinary
# twin: refused before the repair and after.
NAMES = {
    'test_cafe.py': False,
    'test_café.py': True,
    'test_"quoted".py': True,
    'test_back\\slash.py': True,
}


class TestAFileIsKnownByTheNameItHas:
    """BUG-453, the names. Without ``-z`` git prints a name that holds a byte
    outside ASCII, a quote or a backslash inside double quotes, escaped; such
    a name began with neither ``tests/invariants/`` nor ``trader/``, so a
    property file so named moved with the implementation and the pre-commit
    stage said nothing (measured: 0, where the ordinary twin is 1)."""

    @pytest.mark.parametrize('name', sorted(NAMES))
    def test_a_property_file_does_not_move_with_the_implementation(
            self, repo, name):
        import unicodedata
        root, git = repo
        (root / 'tests' / 'invariants' / name).write_text(
            'def test_more():\n    assert True\n')
        (root / 'trader' / 'trading' / 'thing.py').write_text('VALUE = 2\n')
        git('add', '-A')
        printed = git('diff', '--cached', '--name-only').stdout.split('\n')
        assert printed[0].startswith('"tests/invariants/') is NAMES[name], printed
        refused = guard_run(root)
        told = unicodedata.normalize('NFC', refused.stderr)
        assert refused.returncode == 1, told
        assert f'spec:  tests/invariants/{name}' in told, told
        assert 'impl:  trader/trading/thing.py' in told, told
        assert run_guard(root, ALLOW_INVARIANTS_IMPL='1') == 0
        # ... and alone, the property file is no pairing.
        git('reset', '-q', 'HEAD', '--', 'trader/trading/thing.py')
        assert run_guard(root) == 0

    @pytest.mark.parametrize('name', sorted(NAMES))
    def test_an_assertion_that_goes_from_it_needs_the_protocol(self, repo, name):
        root, git = repo
        target = root / 'tests' / 'invariants' / name
        target.write_text('def test_more():\n    x = 1\n    assert x\n')
        git('add', '-A')
        git('commit', '-qm', 'spec: a property')
        target.write_text('def test_more():\n    x = 1\n')
        git('add', '-A')
        assert run_guard(root, message='tidy') == 1
        assert run_guard(root, message=_FULL) == 0


# An assertion that goes from a property file -> (the file, what goes, what is
# put in its place, whether ``str.splitlines`` cuts the removed line of git's
# in two). The first of each pair is the ordinary twin: one line for git and
# for Python alike, refused before the repair and after.
LINE_ENDS = {
    'one ordinary line (the twin of the next two)': (
        b'def test_a():\n    x = 1 ; assert x\n', b' ; assert x\n', b'\n', False),
    'after a form feed, in one line': (
        b'def test_a():\n    x = 1 \x0c; assert x\n', b' \x0c; assert x\n', b'\n',
        True),
    'after a string that holds a U+2028, in one line': (
        'def test_a():\n    x = " "; assert x\n'.encode(), b'; assert x\n',
        b'\n', True),
    'a file whose lines end with a line feed (the twin of the next)': (
        b'import os\ndef test_a():\n    x = 1\n    assert x\n', b'    assert x\n',
        b'    pass\n', False),
    'a file whose lines end with a carriage return alone': (
        b'import os\rdef test_a():\r    x = 1\r    assert x\r', b'    assert x\r',
        b'    pass\r', True),
    # (a line of git's that BEGINS as a comment: what a carriage return begins
    # in it is a line of Python's own)
    'after a comment and a carriage return, in one line': (
        b'def test_a():\n    x = 1\n    # it holds\r    assert x\n',
        b'\r    assert x\n', b'\n', True),
}


class TestALineEndsAtALineFeedAndNowhereElse:
    """BUG-453, the line ends. The patch was read in Python's text mode (a
    carriage return became a line feed on the way) and cut with
    ``str.splitlines``, which also ends a line at a form feed, a U+2028 and six
    more. A removed line that held one before its assertion was cut there; the
    part with the assertion did not begin with ``-``; the assertion went
    unseen (measured: commit-msg stage 0). The proof that each is such a case
    is taken from the patch itself."""

    @pytest.mark.parametrize('how', sorted(LINE_ENDS))
    def test_an_assertion_that_goes_is_seen(self, repo, how):
        root, git = repo
        source, old, new, is_cut = LINE_ENDS[how]
        target = root / 'tests' / 'invariants' / 'test_broken.py'
        target.write_bytes(source)
        compile(source, target.name, 'exec')    # (Python, with the assertion)
        git('add', '-A')
        git('commit', '-qm', 'spec: a test file')
        assert source.count(old) == 1
        target.write_bytes(source.replace(old, new))
        compile(source.replace(old, new), target.name, 'exec')
        git('add', '-A')
        patch = subprocess.run(
            ['git', 'diff', '--cached', '--unified=0', '--', 'tests/invariants/'],
            cwd=root, capture_output=True, check=True, env=GIT_ENV).stdout.decode()
        (removed,) = [line for line in patch.split('\n')
                      if line.startswith('-') and not line.startswith('---')]
        assert 'assert' in removed
        # (as it was read: text mode, then ``splitlines``)
        cut = removed.replace('\r', '\n').splitlines()
        seen_as_it_was_read = any(
            part.startswith('-') and 'assert' in part for part in cut)
        assert seen_as_it_was_read is (not is_cut), cut
        refused = guard_run(root, message='tidy')
        assert refused.returncode == 1, refused.stderr
        assert 'REMOVES properties' in refused.stderr
        assert run_guard(root, message=_FULL) == 0


_SPEC_NAME = 'tests/invariants/test_thing.py'

# Where a property file can be renamed to -> whether pytest still collects it
# as a test file of the spec (``python_files = ["test_*.py"]``).
RENAMED_TO = {
    'tests/invariants/test_other.py': True,
    'tests/invariants/more/test_thing.py': True,
    'tests/invariants/thing_helper.py': False,
    'tests/invariants/thing_test.py': False,
    'tests/invariants/test_thing.py.off': False,
    'tests/invariants/test_thing.txt': False,
    'tests/test_thing.py': False,
    'tests/elsewhere/test_thing.py': False,
    'attic/test_thing.py': False,
}

# What ``diff.renames`` is in the caller's configuration: unset (git finds
# renames), or one of the two answers.
RENAMES_SETTINGS = [None, 'false', 'true']


def _guard_module():
    """The guard, as a module, for its pure functions (the hook itself is
    always run as a process)."""
    import importlib.util
    spec = importlib.util.spec_from_file_location('invariants_guard_names', GUARD)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _rename(root, git, new, renames=None):
    if renames is not None:
        git('config', 'diff.renames', renames)
    (root / new).parent.mkdir(parents=True, exist_ok=True)
    git('mv', _SPEC_NAME, new)


class TestAPropertyFileCannotBeSwitchedOffByRenamingIt:
    """BUG-455. pytest collects ``test_*.py`` and nothing else. Measured in a
    scratch repository before the repair: ``git mv tests/invariants/test_thing.py
    tests/invariants/thing_helper.py`` - no line changed - passed the
    pre-commit stage (0) and the commit-msg stage (0), and the properties in
    that file were never run again; the same file moved out of the directory
    and staged with a change under ``trader/`` passed the pre-commit stage (0),
    because git listed it under its new name alone."""

    @pytest.mark.parametrize('renames', RENAMES_SETTINGS)
    @pytest.mark.parametrize('new', sorted(n for n, kept in RENAMED_TO.items()
                                           if not kept))
    def test_renamed_to_a_name_pytest_does_not_collect_it_is_deleted(
            self, repo, new, renames):
        root, git = repo
        _rename(root, git, new, renames)
        # (no line of it changed: git itself calls it a rename and nothing else)
        assert git('diff', '--cached', '--find-renames', '--shortstat'
                   ).stdout.strip() == '1 file changed, 0 insertions(+), 0 deletions(-)'
        assert run_guard(root) == 0             # (alone it is no pairing)
        refused = guard_run(root, message='a better name')
        assert refused.returncode == 1, refused.stderr
        assert 'REMOVES properties' in refused.stderr
        assert (f'{_SPEC_NAME}: (renamed to {new}: pytest does not collect'
                in refused.stderr), refused.stderr
        assert run_guard(root, message=_FULL) == 0
        assert run_guard(root, message='a better name',
                         ALLOW_SPEC_REVISION='1') == 0

    def test_every_property_line_it_held_is_named_as_removed(self, repo):
        root, git = repo
        _rename(root, git, 'tests/invariants/thing_helper.py')
        told = guard_run(root, message='a better name').stderr
        for line in ('def test_a_property():', 'assert 1 + 1 == 2',
                     'assert 2 + 2 == 4'):
            assert f'{_SPEC_NAME}: {line}' in told, told
        assert '# a rationale comment' not in told

    @pytest.mark.parametrize('renames', RENAMES_SETTINGS)
    @pytest.mark.parametrize('new', sorted(n for n, kept in RENAMED_TO.items()
                                           if kept))
    def test_renamed_from_one_test_name_to_another_it_is_what_it_was(
            self, repo, new, renames):
        """The control: with no line changed, nothing is asked - at either
        stage, and whatever ``diff.renames`` says (with it off, the patch
        showed every line of the file removed, and the same commit was a
        revision on that machine alone)."""
        root, git = repo
        _rename(root, git, new, renames)
        assert run_guard(root) == 0
        accepted = guard_run(root, message='a better name')
        assert accepted.returncode == 0, accepted.stderr

    @pytest.mark.parametrize('renames', RENAMES_SETTINGS)
    def test_what_goes_from_it_in_the_same_commit_is_still_seen(self, repo,
                                                               renames):
        """A rename to another test name is no licence: an assertion that goes
        with it is a removed property, as it always was."""
        root, git = repo
        body = ''.join(f'    assert {n} + {n} == {2 * n}\n' for n in range(1, 13))
        _spec(root).write_text('def test_a_property():\n' + body)
        git('add', '-A')
        git('commit', '-qm', 'spec: twelve assertions')
        _rename(root, git, 'tests/invariants/test_other.py', renames)
        (root / 'tests' / 'invariants' / 'test_other.py').write_text(
            'def test_a_property():\n' + body.replace('    assert 7 + 7 == 14\n', ''))
        git('add', '-A')
        refused = guard_run(root, message='a better name')
        assert refused.returncode == 1 and 'assert 7 + 7 == 14' in refused.stderr
        assert run_guard(root, message=_FULL) == 0

    @pytest.mark.parametrize('renames', RENAMES_SETTINGS)
    @pytest.mark.parametrize('new', sorted(RENAMED_TO))
    def test_it_is_a_file_of_the_spec_for_the_pairing_rule_whatever_it_is_called_now(
            self, repo, new, renames):
        """A file that WAS under tests/invariants is a spec file: renamed
        anywhere, to anything, it does not move with the implementation."""
        root, git = repo
        _rename(root, git, new, renames)
        (root / 'trader' / 'trading' / 'thing.py').write_text('VALUE = 2\n')
        git('add', '-A')
        refused = guard_run(root)
        assert refused.returncode == 1, (new, refused.stderr)
        assert f'spec:  {_SPEC_NAME}' in refused.stderr, refused.stderr
        assert 'impl:  trader/trading/thing.py' in refused.stderr
        assert run_guard(root, ALLOW_INVARIANTS_IMPL='1') == 0

    def test_a_file_that_was_never_of_the_spec_is_renamed_freely(self, repo):
        """The other direction: the rule is about what WAS a property file. A
        test file outside the spec renamed beside a change under trader/, or
        to a name pytest does not collect, asks for nothing."""
        root, git = repo
        (root / 'tests' / 'test_plain.py').write_text(
            'def test_plain():\n    assert True\n')
        git('add', '-A')
        git('commit', '-qm', 'a test outside the spec')
        git('mv', 'tests/test_plain.py', 'tests/plain_helper.py')
        (root / 'trader' / 'trading' / 'thing.py').write_text('VALUE = 2\n')
        git('add', '-A')
        assert run_guard(root) == 0
        assert run_guard(root, message='tidy') == 0

    def test_renaming_it_is_deleting_it_no_more_and_no_less(self, repo):
        """"Treated as deleted": a file named like a test that holds no
        property line can be deleted without a word, and so it can be renamed;
        the file with properties is refused either way."""
        root, git = repo
        (root / 'tests' / 'invariants' / 'test_support.py').write_text(
            'VALUE = 1\n\n\ndef helper():\n    return VALUE\n')
        git('add', '-A')
        git('commit', '-qm', 'spec: a module named like a test, with none in it')
        git('mv', 'tests/invariants/test_support.py',
            'tests/invariants/support.py')
        assert run_guard(root, message='a better name') == 0
        git('reset', '-q', '--hard')
        git('rm', '-q', 'tests/invariants/test_support.py')
        assert run_guard(root, message='not needed') == 0
        git('reset', '-q', '--hard')
        git('rm', '-q', _SPEC_NAME)
        assert run_guard(root, message='not needed') == 1
        git('reset', '-q', '--hard')
        _rename(root, git, 'tests/invariants/thing_helper.py')
        assert run_guard(root, message='a better name') == 1

    def test_a_renamed_file_whose_committed_content_cannot_be_had_held_properties(
            self):
        """The safe direction, on the function alone: nothing shows that the
        file held no property, so it is taken to have held some."""
        guard = _guard_module()
        new = 'tests/invariants/thing_helper.py'
        found = guard.renamed_out_of_collection(
            renames=lambda: [(_SPEC_NAME, new)], committed=lambda path: None)
        assert found == {_SPEC_NAME: [guard.NOT_COLLECTED.format(new=new)]}
        assert guard.renamed_out_of_collection(
            renames=lambda: [(_SPEC_NAME, new)],
            committed=lambda path: 'VALUE = 1\n') == {}
        assert guard.renamed_out_of_collection(
            renames=lambda: [(_SPEC_NAME, 'tests/invariants/test_other.py'),
                             ('tests/test_plain.py', 'tests/plain.py')],
            committed=lambda path: None) == {}

    def test_what_a_test_file_of_the_spec_is(self):
        guard = _guard_module()
        for name, kept in RENAMED_TO.items():
            assert guard.is_test_file(name) is kept, name
        assert guard.is_test_file(_SPEC_NAME)
        # ... and it is pytest's own setting that says what is collected here.
        assert 'python_files = ["test_*.py"]' in (REPO / 'pyproject.toml').read_text()
