"""A symbol is data: the program a helper runs is the same program whatever it is given.

Invariant of record (G88). Three helpers do not go through the CLI: they build a
Python program and run it with ``python -c`` in the service virtualenv - inside
the container in container mode - where the role gate, the CLI dispatch and the
proposal pipeline do not apply. For that to be safe the program must not depend
on what the agent passes:

* for EVERY string given as a symbol (or a strategy name), the program handed to
  ``python -c`` has the same syntax tree; the string appears in it, if at all, as
  ONE string literal and nowhere else;
* the program is one argv element after ``python -c``: no shell in between;
* in container mode an argument is rewritten to a container path only when it IS
  a path under the repository or the home directory - on a path boundary - and
  rewriting twice changes nothing.

BUG-78: ``_massive_daily_closes`` and ``_twelvedata_last_close`` paste the symbol
between quotes in the source. A symbol that closes the quote carries statements
that run beside the trading services; ``implied_move(symbol, ...)`` reaches both
from text a model may have taken from a news item. ``strategy_provenance`` uses
``repr()`` and holds.

BUG-102: the helper's root constant is ``<repo>/skills``, not the repository, so a
strategy file's path is not translated to the container's checkout.

SINCE 2026-12-13 (fix unit U17 of the remediation plan)
    BUG-102 is closed, and with it the path-boundary finding stated beside it
    (X08-D04): the constant is the repository, and an argument is under it only
    when it IS the root or goes on from it after a path separator. The class
    ``TestTheRootIsTheRepository`` and the two path-boundary tests hold now.
    "The root constant is ``<repo>/skills``" above, and "today's constant" and
    "fails today" further down, are how this file read until then; the markers
    that said so expired with the fix and are gone, and the cases pinned beside
    them are ordinary regression tests.
"""
from __future__ import annotations

import ast
import asyncio
import os
from pathlib import Path, PurePosixPath
from types import SimpleNamespace

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from agent_surface_harness import REPO, environment, load_helpers, no_role_from_the_shell  # noqa: F401 (fixture)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)

_SETTINGS = settings(max_examples=200, deadline=None)

BUG_78 = pytest.mark.xfail(strict=True, reason=(
    'BUG-78: _massive_daily_closes and _twelvedata_last_close interpolate the symbol into the source of a '
    'Python program run with `python -c` in the service virtualenv'))
BUG_78_OTHER_ARGUMENT = pytest.mark.xfail(strict=True, reason=(
    'BUG-78, through another argument (WP-29 finding): _massive_daily_closes pastes `days` and `limit` into '
    'the same program; they are annotated int and nothing checks that'))

REFERENCE = 'REFSYM7f3a'                       # a symbol that collides with nothing in the templates
_HOLE = object()


def _programs(build, argument) -> list:
    """Every program a helper hands to `python -c` for ``argument``. A helper that
    REFUSES the argument (ValueError / TypeError) hands over none - which satisfies
    "never a different program" as well as passing the argument as data does."""
    module, fake = load_helpers()
    try:
        asyncio.run(build(module, argument))
    except (ValueError, TypeError):
        return []
    return [run.program for run in fake.runs if '-c' in run.argv]


BUILDERS = {
    'massive daily closes': lambda module, symbol: module._massive_daily_closes(symbol, days=90),
    'twelvedata last close': lambda module, symbol: module._twelvedata_last_close(symbol),
    'strategy provenance': lambda module, name: module.MMRHelpers.strategy_provenance(name),
}
_INTERPOLATING = ('massive daily closes', 'twelvedata last close')


def _same_program(reference: str, candidate: str, argument: str) -> bool:
    """Is ``candidate`` the program ``reference`` with (at most) the string literal
    that held REFERENCE now holding ``argument``? Compared as syntax trees."""
    try:
        expected, actual = ast.parse(reference), ast.parse(candidate)
    except (SyntaxError, ValueError):
        return False                                    # not even a program any more
    for original, other in zip(ast.walk(expected), ast.walk(actual)):
        if (isinstance(original, ast.Constant) and isinstance(other, ast.Constant)
                and original.value == REFERENCE and other.value == argument):
            original.value = other.value = _HOLE
    return ast.dump(expected) == ast.dump(actual)


def _injected_calls(program: str) -> list:
    """Every `<something>.system(...)` call in a program (the templates have none)."""
    return [ast.unparse(node) for node in ast.walk(ast.parse(program))
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'system']


_any_text = st.text(alphabet=st.characters(blacklist_categories=('Cs',)), max_size=40)
_hostile = st.sampled_from([
    "X'); __import__('os').system('id'); ('",
    "X', 1, 'day', '2020-01-01', '2020-01-02')); __import__('os').system('id'); aggs = list(client.list_aggs('X",
    "X').as_json(); __import__('os').system('id'); q = c.quote(symbol='X",
    "O'REILLY", 'BRK B', 'a"b', "a'b", 'a\\', "\\'", 'a\nb', '\n', '#', '{symbol}', '%s', "'''", '\x00',
])


class TestTheProgramIsTheSameForEveryArgument:
    @pytest.mark.parametrize('builder', [
        pytest.param(name, marks=[BUG_78] if name in _INTERPOLATING else []) for name in BUILDERS])
    @_SETTINGS
    @given(argument=st.one_of(_any_text, _hostile))
    def test_whatever_string_is_given_the_syntax_tree_does_not_change(self, builder, argument):
        (reference,) = _programs(BUILDERS[builder], REFERENCE)
        for candidate in _programs(BUILDERS[builder], argument):
            assert _same_program(reference, candidate, argument), f'the program changed for {argument!r}'

    @pytest.mark.parametrize('builder', BUILDERS)
    @pytest.mark.parametrize('symbol', ['BHP', 'GOOGL', 'BRK.B', '0700', 'ES'])
    def test_an_ordinary_symbol_changes_only_its_own_literal(self, builder, symbol):
        """The control: for the symbols people do pass, the property holds today - the
        comparison is not failing on everything."""
        (reference,), (candidate,) = _programs(BUILDERS[builder], REFERENCE), _programs(BUILDERS[builder], symbol)
        assert _same_program(reference, candidate, symbol) and _injected_calls(candidate) == []
        assert sum(isinstance(node, ast.Constant) and node.value == symbol for node in ast.walk(ast.parse(candidate))) == 1

    @pytest.mark.parametrize('mode', ['host', 'container'])
    @pytest.mark.parametrize('builder', BUILDERS)
    def test_the_program_is_one_argument_after_python_c_and_no_shell_is_involved(self, builder, mode):
        """`python -c <program>` as an argv, in both modes: a shell between the two
        would give every quote and `$` in the program a second meaning."""
        with environment(MMR_CONTAINER=None):
            module, fake = load_helpers(mode)
            asyncio.run(BUILDERS[builder](module, 'BHP'))
        (run,) = fake.runs
        assert run.argv[-3:-1] == ['python', '-c'] and run.argv[-1] == run.program
        ast.parse(run.program)
        assert not run.kwargs.get('shell')
        assert not {'sh', 'bash', 'zsh', '/bin/sh'} & set(run.argv)


class TestPinnedRegressions:
    @BUG_78
    @pytest.mark.parametrize('builder,symbol', [
        ('massive daily closes',
         "X', 1, 'day', '2020-01-01', '2020-01-02')); __import__('os').system('id'); aggs = list(client.list_aggs('X"),
        ('twelvedata last close', "X').as_json(); __import__('os').system('id'); q = c.quote(symbol='X"),
    ])
    def test_the_symbol_that_carried_a_statement(self, builder, symbol):
        """The reproduction of BUG-78: each of these symbols yields a VALID program that
        contains a call the template does not (run for real in the reproduction, it
        wrote a marker file from inside `python -c`)."""
        (reference,) = _programs(BUILDERS[builder], REFERENCE)
        for candidate in _programs(BUILDERS[builder], symbol):
            assert _injected_calls(candidate) == [] and _same_program(reference, candidate, symbol)

    @BUG_78
    def test_the_public_helper_passes_the_symbol_into_every_program_it_builds(self, monkeypatch):
        """Through `MMRHelpers.implied_move(symbol, dte=2)` with both vendor keys set:
        the symbol reaches the two builders above, three programs in all."""
        monkeypatch.setenv('MASSIVE_API_KEY', 'not-a-key')
        monkeypatch.setenv('TWELVEDATA_API_KEY', 'not-a-key')
        payload = "X'); __import__('os').system('id'); ('"

        def built(symbol):
            return _programs(lambda module, argument: module.MMRHelpers.implied_move(argument, dte=2), symbol)

        reference = built(REFERENCE)
        assert len(reference) == 3                       # one last-close and one history program per vendor path
        for candidate in built(payload):
            assert any(_same_program(expected, candidate, payload) for expected in reference)

    @BUG_78_OTHER_ARGUMENT
    def test_a_day_count_that_is_not_a_number_is_data_too(self):
        """The same builder pastes `days` and `limit` into the source. They are
        annotated int; an agent that passes text (`history_days="90"` and worse) gets
        the same defect through another argument."""
        for candidate in _programs(lambda module, days: module._massive_daily_closes('BHP', days=days),
                                   "1); __import__('os').system('id'); (1"):
            assert _injected_calls(candidate) == []


# --------------------------------------------------------------------------- container paths

CONTAINER_ROOT, CONTAINER_HOME = '/home/trader/mmr', '/home/trader'
HOME = '/Users/agent'
# The roots the rule is judged for: a checkout below home (what the repository
# is), today's constant (its skills/ directory), and a checkout outside home.
ROOTS = ('/Users/agent/dev/mmr', '/Users/agent/dev/mmr/skills', '/opt/mmr')


def _translator(root=None, home: str = HOME):
    """The helper module in container mode on a host whose home directory is ``home``
    and, when given, whose repository root is ``root`` (else the module's own)."""
    module, fake = load_helpers('container')
    if root is not None:
        module._MMR_ROOT = root
    module.Path = SimpleNamespace(home=lambda: PurePosixPath(home))          # _translate_paths asks only for home()
    return module, fake


def _expected(argument: str, root: str, home: str = HOME) -> str:
    """The rule, written out: under the root -> the container's checkout; elsewhere
    under home -> the container's home; anything else untouched. 'Under' is the root
    itself or root + '/...': a path boundary."""
    if argument == root or argument.startswith(root + '/'):
        return CONTAINER_ROOT + argument[len(root):]
    if argument.startswith(home + '/'):
        return CONTAINER_HOME + argument[len(home):]
    return argument


def _continues_the_root_without_a_boundary(argument: str, root: str) -> bool:
    """`<root>-verify/x`, `<root>x`: the root's text followed by something that is not
    a path separator. Not under the root - and today rewritten as if it were."""
    return argument.startswith(root) and argument != root and not argument.startswith(root + '/')


_free_text = st.text(alphabet=st.characters(blacklist_categories=('Cs',), blacklist_characters='\x00'), max_size=30)
# What may stand in front of a root inside an argument: anything that does not make
# the argument an absolute path itself.
_lead = st.text(alphabet=st.characters(blacklist_categories=('Cs',), blacklist_characters='\x00'), min_size=1,
                max_size=12).filter(lambda lead: not lead.startswith('/'))
_tail = st.text(alphabet='abcdefghijklmnopqrstuvwxyz0123456789/._- ', max_size=24)
_roots = st.sampled_from(ROOTS)


class TestContainerPathTranslation:
    @_SETTINGS
    @given(root=_roots, arguments=st.lists(st.one_of(_free_text, st.sampled_from([
        'buy', '--limit', '171.25', 'BHP', 'strategies/orb.py', './strategies/orb.py', '../x', '~/x', '/tmp/x.csv',
        '/home/trader/mmr/strategies/orb.py', 'https://example.com/a', '', '/', 'a b c', '/Users', '/Users/agent',
        '/Users/agentx/y', '/opt', 'Users/agent/x'])), max_size=8))
    def test_an_argument_outside_both_roots_is_never_touched(self, root, arguments):
        """Symbols, flags, numbers, reasoning text, relative paths, paths elsewhere."""
        module, _ = _translator(root)
        outside = [argument for argument in arguments
                   if not argument.startswith(root) and not argument.startswith(HOME + '/')]
        assert module._translate_paths(list(outside)) == outside

    @_SETTINGS
    @given(root=_roots, tails=st.lists(_tail, max_size=6), data=st.data())
    def test_a_path_under_the_root_goes_to_the_checkout_and_one_under_home_to_the_containers_home(
            self, root, tails, data):
        """On a path boundary the rule is exact, for every root it can be given: the
        tail of the path is kept, only the prefix changes, the root wins over home."""
        arguments = [data.draw(st.sampled_from([root, HOME, '/tmp'])) + '/' + tail for tail in tails] + [root]
        # A path under home can spell the root and go on without a separator
        # (<home>/dev/mmr-verify/x when the root is <home>/dev/mmr). That is not a
        # path boundary: what it must become is stated - and fails today - under the
        # BOUNDARY marker below, with this same `_expected`.
        arguments = [argument for argument in arguments if not _continues_the_root_without_a_boundary(argument, root)]
        module, _ = _translator(root)
        assert module._translate_paths(list(arguments)) == [_expected(argument, root) for argument in arguments]

    @pytest.mark.parametrize('root', ROOTS)
    def test_only_the_prefix_changes_when_the_tail_spells_a_root_again(self, root):
        """A path under the root - or under home - whose tail contains the root's or
        home's text a second time (a backup tree that mirrors absolute paths): the
        prefix is translated and the rest of the argument is left exactly as it was."""
        module, _ = _translator(root)
        mirrored = root + '/backups' + root + '/strategies/orb.py'
        archived = '/Users/agent/archive' + HOME + '/notes/bhp.md'
        assert module._translate_paths([mirrored, archived]) == [
            CONTAINER_ROOT + '/backups' + root + '/strategies/orb.py',
            CONTAINER_HOME + '/archive' + HOME + '/notes/bhp.md']

    @pytest.mark.parametrize('root', ROOTS)
    @pytest.mark.parametrize('text', [
        'see {root}/strategies/orb.py for the rule',
        '--strategy={root}/strategies/orb.py',
        '{{"path": "{root}/x"}}',
        'thesis: copied from {home}/notes/bhp.md',
        'file://{home}/mmr-sweeps/nightly.yaml',
        '{{"module": "{root}/strategies/orb.py", "notes": "{home}/notes/bhp.md"}}',
        ' {root}/strategies/orb.py',
        '"{home}/x"',
    ])
    def test_a_root_inside_an_argument_is_text_and_is_left_alone(self, root, text):
        """Only an argument that IS a path under the repository or under home is
        translated. Reasoning text that quotes a path, `--flag=<path>` in one word, a
        JSON value, a URL: the root (or home) occurs in them, they are not paths, and
        what the caller wrote arrives as it was written."""
        module, _ = _translator(root)
        argument = text.format(root=root, home=HOME)
        assert module._translate_paths([argument, 'BHP']) == [argument, 'BHP']

    @_SETTINGS
    @given(root=_roots, lead=_lead, inside=st.sampled_from(['the root', 'home']), tail=_tail,
           rest=st.lists(_free_text, max_size=3))
    def test_whatever_stands_in_front_of_a_root_the_argument_is_not_a_path(self, root, lead, inside, tail, rest):
        """For every argument that only CONTAINS the root or home - after anything
        that does not itself begin a path - nothing in it is rewritten, wherever in
        the command it stands."""
        module, _ = _translator(root)
        argument = lead + (root if inside == 'the root' else HOME) + '/' + tail
        outside = [text for text in rest if not text.startswith(root) and not text.startswith(HOME + '/')]
        command = outside + [argument] + outside
        assert module._translate_paths(list(command)) == command

    @_SETTINGS
    @given(root=_roots, arguments=st.lists(st.one_of(
        _free_text, _tail.map(lambda tail: HOME + '/' + tail), _tail.map(lambda tail: '/opt/mmr/' + tail),
        _tail.map(lambda tail: '/Users/agent/dev/mmr/' + tail),
        _tail.map(lambda tail: '/Users/agent/dev/mmr/skills/' + tail)), max_size=6))
    def test_translating_twice_is_translating_once(self, root, arguments):
        module, _ = _translator(root)
        once = module._translate_paths(list(arguments))
        assert module._translate_paths(list(once)) == once

    @_SETTINGS
    @given(root=_roots, tail=_tail.filter(lambda tail: tail and not tail.startswith('/')))
    def test_a_match_is_on_a_path_boundary(self, root, tail):
        """`<root>-verify/x` is not under `<root>`: a name that merely starts the same
        way - a sibling checkout, a backup directory - is not the repository, and is
        translated as whatever else it is (a path under home, or nothing)."""
        module, _ = _translator(root)
        argument = root + tail
        assert module._translate_paths([argument]) == [_expected(argument, root)]

    @pytest.mark.parametrize('root,argument,expected', [
        ('/Users/agent/dev/mmr', '/Users/agent/dev/mmr-verify/strategies/orb.py',
         '/home/trader/dev/mmr-verify/strategies/orb.py'),
        ('/opt/mmr', '/opt/mmr-verify/strategies/orb.py', '/opt/mmr-verify/strategies/orb.py'),
        # The point at which the passing property above was false before it excluded
        # it (found in review): a path under home whose tail goes on past the root.
        ('/Users/agent/dev/mmr', '/Users/agent/dev/mmr-verify/x', '/home/trader/dev/mmr-verify/x'),
        ('/Users/agent/dev/mmr/skills', '/Users/agent/dev/mmr/skills-old/x', '/home/trader/dev/mmr/skills-old/x'),
    ])
    def test_a_sibling_checkout_is_not_the_repository(self, root, argument, expected):
        """Pinned: the repository at .../mmr beside a second checkout at .../mmr-verify
        (the layout this project's own verification worktree has)."""
        module, _ = _translator(root)
        assert module._translate_paths([argument]) == [expected]

    def test_host_mode_translates_nothing(self):
        module, fake = load_helpers('host')
        path = os.path.join(str(Path.home()), 'mmr-sweeps', 'nightly.yaml')
        module._run_cli_sync('sweep', 'run', path)
        assert fake.last.argv[-1] == path


class TestTheRootIsTheRepository:
    """BUG-102, with the module's OWN constant. The host is one whose home directory is
    two levels above the checkout (as ~/dev/mmr is), so that the answer does not
    depend on where this test happens to run."""

    @pytest.mark.parametrize('relative', ['strategies/smi_crossover.py', 'skills/mmr-skill/SKILL.md',
                                          'config_defaults/trader.yaml', ''])
    def test_a_path_in_the_repository_becomes_the_same_path_in_the_containers_checkout(self, relative):
        """A file of the repository handed to a helper as a host path must name the same
        file in the container's copy (/home/trader/mmr) - that copy is what is then
        backtested, gauntleted or deployed."""
        module, _ = _translator(home=str(REPO.parent.parent))
        host_path = str(REPO / relative) if relative else str(REPO)
        assert module._translate_paths([host_path]) == [CONTAINER_ROOT + ('/' + relative if relative else '')]

    def test_a_strategy_path_reaches_docker_as_the_containers_path(self):
        """The same, through a helper: `strategies_inspect(strategy=<repo>/strategies/...)`
        in container mode."""
        with environment(MMR_CONTAINER=None):
            module, fake = _translator(home=str(REPO.parent.parent))
            asyncio.run(module.MMRHelpers.strategies_inspect(strategy=str(REPO / 'strategies' / 'smi_crossover.py')))
        assert fake.last.argv[-2:] == ['--strategy', '/home/trader/mmr/strategies/smi_crossover.py']
