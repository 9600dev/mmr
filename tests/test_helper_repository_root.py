"""The skill helper knows where the repository is (BUG-102).

``skills/mmr-skill/scripts/mmr_helpers.py`` had one constant for the repository
and used it three ways: it was the project ``uv run`` is pointed at, the working
directory of every command a helper starts, and - in container mode - the prefix
``_translate_paths`` rewrites to the container's checkout (/home/trader/mmr).

From the day the skills moved under ``skills/`` the constant named
``<repo>/skills``. ``uv`` still found the project by walking up, so the helpers
kept working and nothing looked: a strategy file handed over as an absolute host
path - the documented way - went to a path the container does not have, and
``strategy_create`` on the host wrote ``<repo>/skills/strategies/x.py``.

The repair makes the constant the repository for the first use and the third.
The second - the directory a command is STARTED in - is not moved: it has a
constant of its own, which is what it was. Moving it is the owner's decision,
and the last section of this file says why and pins both sides of it.

The invariant of record is tests/invariants/test_sdk_script_is_one_program.py (a
repository path names the same file in the container's checkout; a match is on a
path boundary; only an argument that IS a path is translated). This file holds
what the repair has to hold beside it:

* the constant is held against the CHECKOUT - ``<root>/pyproject.toml`` and
  ``<root>/trader/mmr_cli.py`` exist - and so is the project ``uv`` is given on
  the host;
* the translation rule for hosts that are PARAMETERS: any checkout and any home
  directory, the one below, beside or above the other, where the spec states it
  for three fixed roots;
* none of it touches a command that places or cancels an order. Those carry no
  path: in container mode they are word for word what they are on the host, and
  an exit an agent asks for reaches trader_service's order entry as the same one
  order either way;
* the words in FRONT of such a command in container mode - `docker exec -i -w
  /home/trader/mmr ... <container>` - carry one, and it is not the host's:
  docker's own words are not translated, on any host. (They were, and with the
  repository for a root that lost every command through the container on a
  host whose checkout is /home/trader or /home: the section "docker's own
  words".);
* the constant is computed while the module is IMPORTED, from where the file is,
  and a helper file is not always where the repository keeps it. The root is
  the fourth directory up only where ``uv``, pointed at the third, already ran
  the fourth one's project: the fourth IS the repository and the third is no
  project of its own. For a copy anywhere else nothing raises, the root is what
  it was before the repair - three directories up - and an exit asked of the
  copy is still the command it was;
* a command is started where it always was, so on the host nothing an exit
  meets is new: the project ``uv`` runs, the working directory, the environment
  and the words are the ones before the repair. A relative path in the session's
  environment is read against the directory it was always read against.
"""
from __future__ import annotations

import ast
import asyncio
import contextlib
import functools
import importlib.util
import inspect
import itertools
import os
import subprocess
import types
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
from hypothesis import assume, given, settings
from hypothesis import strategies as st
from ib_async import Contract

from agent_surface_harness import (HELPERS_PATH, NO_SUCH_MARKER, PLAUSIBLE_ARGUMENTS, REPO,  # noqa: F401
                                   STATE_CHANGING_HELPERS, AccountRpc, FakeSubprocess, Holding, InProcessMmr,
                                   RecordingSdk, SentOrder, environment, load_helpers, no_role_from_the_shell,
                                   run_mmr, sdk_over, sealed)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from trader.container import Container

_SETTINGS = settings(max_examples=200, deadline=None)

CONTAINER_ROOT, CONTAINER_HOME = '/home/trader/mmr', '/home/trader'


# --------------------------------------------------------------------------- the constant

def test_the_root_is_the_checkout_the_helper_file_is_in():
    """The check that was missing when the file moved: the root is a directory that
    HAS the project file and the CLI the helpers start, and the helper file is in
    it where the skill loader finds it."""
    module, _ = load_helpers()
    root = Path(module._MMR_ROOT)
    assert (root / 'pyproject.toml').is_file()
    assert (root / 'trader' / 'mmr_cli.py').is_file()
    assert root / 'skills' / 'mmr-skill' / 'scripts' / 'mmr_helpers.py' == HELPERS_PATH
    assert root == REPO


def test_the_directory_the_root_was_is_no_project_of_its_own():
    """What makes the move of the constant safe for `uv`: `<repo>/skills`, which
    `uv run --project` was pointed at until the repair, holds no project file, so
    uv walked up from it to the one in the repository - the file it is pointed at
    now. (A pyproject.toml in skills/ would be another project with another
    environment, and the helper would keep the root it had: see the copies
    below.)"""
    assert not (REPO / 'skills' / 'pyproject.toml').exists()


def test_the_root_is_where_the_file_is_not_where_it_was_reached_from(tmp_path, monkeypatch):
    """A skill directory is often LINKED into the place an agent loads skills from
    (~/.claude/skills/mmr-skill -> <repo>/skills/mmr-skill), and the process that
    loads it runs somewhere else again. The root is the checkout the file is
    really in - not three directories above the link, and not the working
    directory."""
    link = tmp_path / 'skills' / 'mmr-skill'
    link.parent.mkdir()
    link.symlink_to(HELPERS_PATH.parent.parent, target_is_directory=True)
    elsewhere = tmp_path / 'elsewhere'
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    spec = importlib.util.spec_from_file_location('mmr_helpers_through_a_link', link / 'scripts' / 'mmr_helpers.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module._MMR_ROOT == str(REPO)
    assert module._STARTED_IN == str(REPO / 'skills')            # and so is the directory a command is started in


# Every way a helper starts a command. The first three go through _invoke; the
# last two call subprocess.run themselves (to pipe an answer to a prompt).
ENTRY_POINTS = {
    'a text helper': lambda module: module._run_cli_sync('orders'),
    'a JSON helper': lambda module: module._run_cli_json_sync('proposals'),
    'an SDK script': lambda module: module._run_sdk_script_sync('print(1)'),
    'close_all_positions': lambda module: asyncio.run(module.MMRHelpers.close_all_positions()),
    'universe_delete': lambda module: asyncio.run(module.MMRHelpers.universe_delete('old_watchlist')),
}


# Where every command is started: three directories up from the helper file, as
# before the repair. (Why it is not the repository: the last section.)
STARTED_IN = REPO / 'skills'


@pytest.mark.parametrize('entry', ENTRY_POINTS)
def test_on_the_host_uv_is_pointed_at_the_repository_and_the_command_is_started_where_it_always_was(entry):
    """Host mode: `uv run --project <repo>` - the directory that holds
    pyproject.toml, not one uv has to walk up from - started in `<repo>/skills`,
    the directory every helper command was started in before the repair."""
    module, fake = load_helpers('host')
    ENTRY_POINTS[entry](module)
    run = fake.last
    assert run.argv[:4] == ['uv', 'run', '--project', str(REPO)]
    assert run.kwargs['cwd'] == str(STARTED_IN) == str(HELPERS_PATH.parent.parent.parent)


@pytest.mark.parametrize('entry', ENTRY_POINTS)
def test_in_container_mode_the_command_runs_in_the_containers_checkout(entry):
    """Container mode, in this checkout: docker is told the container's own checkout,
    and the docker client itself is started where it always was - a directory
    that exists.

    (Until 2026-12-14 this said "container mode is unchanged by the constant",
    and that was false. With the repository for a root, docker's own
    `-w /home/trader/mmr` was itself a path in the checkout on a host whose
    checkout is /home/trader or /home, and it was rewritten: docker was told to
    work in a directory the container does not have and started nothing. That
    docker is told the container's checkout on EVERY host is not a property of
    the constant but of _invoke, which does not translate docker's own words:
    the section "docker's own words" below.)"""
    module, fake = load_helpers('container')
    ENTRY_POINTS[entry](module)
    run = fake.last
    assert run.argv[:5] == ['docker', 'exec', '-i', '-w', CONTAINER_ROOT]
    assert run.kwargs['cwd'] == str(STARTED_IN) and STARTED_IN.is_dir()


# --------------------------------------------------------------------------- the rule, for any host

_name = st.text(alphabet='abcdefghijklmnopqrstuvwxyz0123456789._- ', min_size=1, max_size=8)
_absolute = st.lists(_name, min_size=1, max_size=4).map(lambda names: '/' + '/'.join(names))
_tail = st.text(alphabet='abcdefghijklmnopqrstuvwxyz0123456789/._- ', max_size=24)
_free_text = st.text(alphabet=st.characters(blacklist_categories=('Cs',)), max_size=30)
_words = st.sampled_from(['sell', '--limit', '171.25', 'BHP', 'strategies/orb.py', './strategies/orb.py', '../x',
                          '~/x', '', '/', 'a b c', 'https://example.com/a', CONTAINER_ROOT, CONTAINER_HOME,
                          CONTAINER_ROOT + '/strategies/orb.py', CONTAINER_HOME + '/mmr-sweeps/nightly.yaml'])


@st.composite
def _hosts(draw):
    """(checkout, home directory) of a host: the checkout below home (a developer's
    machine), beside it (/opt/mmr), home below the checkout, the two the same."""
    first, second = draw(_absolute), draw(_absolute)
    return draw(st.sampled_from([(first + second, first), (first, second), (first, first + second), (first, first)]))


def _under(path: str, directory: str) -> bool:
    """``path`` IS ``directory`` or lies below it: a path boundary."""
    return path == directory or path.startswith(directory + '/')


@functools.lru_cache(maxsize=None)
def _helpers_in_container_mode():
    return load_helpers('container')[0]


def _translate(host, arguments) -> list:
    """What the helper makes of ``arguments`` in container mode on ``host``."""
    root, home = host
    module = _helpers_in_container_mode()
    module._MMR_ROOT = root
    module.Path = SimpleNamespace(home=lambda: home)             # _translate_paths asks only for str(Path.home())
    return module._translate_paths(list(arguments))


class TestTheRuleForAnyHost:
    @_SETTINGS
    @given(host=_hosts(), arguments=st.lists(st.one_of(_free_text, _absolute, _words), max_size=8))
    def test_an_argument_under_neither_root_is_left_exactly_as_it_is(self, host, arguments):
        """Flags, numbers, symbols, text, relative paths, paths somewhere else - and
        the container's own paths: what is not in the checkout and not below home
        arrives as it was written."""
        root, home = host
        outside = [argument for argument in arguments
                   if not _under(argument, root) and not argument.startswith(home + '/')]
        assert _translate(host, outside) == outside

    @_SETTINGS
    @given(host=_hosts(), lead=_free_text.filter(lambda lead: lead and not lead.startswith('/')),
           inside=st.sampled_from(['the checkout', 'home']), tail=_tail)
    def test_an_argument_that_only_contains_a_root_is_text(self, host, lead, inside, tail):
        """Reasoning that quotes a path, `--flag=<path>` in one word: not a path."""
        root, home = host
        argument = lead + (root if inside == 'the checkout' else home) + '/' + tail
        assert _translate(host, [argument, 'BHP']) == [argument, 'BHP']

    @_SETTINGS
    @given(host=_hosts(), tail=_tail)
    def test_a_path_in_the_checkout_names_the_same_path_in_the_containers_checkout(self, host, tail):
        """The checkout itself and everything below it, whatever the home directory is
        (the checkout wins where a path is below both): only the prefix changes."""
        root, _ = host
        assert _translate(host, [root, root + '/' + tail]) == [CONTAINER_ROOT, CONTAINER_ROOT + '/' + tail]

    @_SETTINGS
    @given(host=_hosts(), tail=_tail)
    def test_a_path_below_home_and_outside_the_checkout_names_the_same_path_below_the_containers_home(
            self, host, tail):
        root, home = host
        argument = home + '/' + tail
        assume(not _under(argument, root))
        assert _translate(host, [argument]) == [CONTAINER_HOME + '/' + tail]

    @_SETTINGS
    @given(host=_hosts(), more=_tail.filter(lambda more: more and not more.startswith('/')))
    def test_a_name_that_only_begins_like_the_checkout_is_not_in_it(self, host, more):
        """`<root>-verify/x`, `<root>.bak`, `<root>x`: the checkout's text and then
        something that is not a path separator. It is a sibling - a second checkout,
        a backup - and is translated as whatever else it is: a path below home, or
        nothing. (Stated without the checkout's rule at all.)"""
        root, home = host
        sibling = root + more
        expected = CONTAINER_HOME + sibling[len(home):] if sibling.startswith(home + '/') else sibling
        assert _translate(host, [sibling]) == [expected]

    @_SETTINGS
    @given(host=_hosts(), data=st.data())
    def test_translating_twice_is_translating_once_where_the_host_is_not_laid_out_like_the_container(
            self, host, data):
        """Idempotent - on a host whose checkout and home are neither the container's
        two directories, nor above them, nor below them. (Without that it cannot
        hold for any rule: on a host whose checkout is /home/trader/mmr/sub, the
        container path of <checkout>/sub/x IS a path in the host's checkout.)"""
        root, home = host
        assume(not any(_under(here, there) or _under(there, here)
                       for here in (root, home) for there in (CONTAINER_ROOT, CONTAINER_HOME)))
        arguments = data.draw(st.lists(st.one_of(
            _free_text, _absolute, _words, _tail.map(lambda tail: root + '/' + tail),
            _tail.map(lambda tail: home + '/' + tail), _tail.map(lambda tail: root + tail)), max_size=6))
        once = _translate(host, arguments)
        assert _translate(host, once) == once


# The hosts the documents and this project's own worktrees have: (checkout, home).
MAC, LINUX, OUTSIDE_HOME, WORKTREE = (
    ('/Users/you/dev/mmr', '/Users/you'), ('/home/you/src/mmr', '/home/you'), ('/opt/mmr', '/Users/you'),
    ('/Users/you/dev/mmr/.claude/worktrees/wf_1', '/Users/you'))

# What a helper is really handed on them, and what the container has to be given.
HANDED = {
    # skills/mmr-skill/SKILL.md names a strategy by its absolute host path.
    'the documented strategy path': (MAC, '/Users/you/dev/mmr/strategies/opening_range_breakout.py',
                                     '/home/trader/mmr/strategies/opening_range_breakout.py'),
    'a file below skills/': (MAC, '/Users/you/dev/mmr/skills/mmr-skill/SKILL.md',
                             '/home/trader/mmr/skills/mmr-skill/SKILL.md'),
    'the checkout itself': (MAC, '/Users/you/dev/mmr', '/home/trader/mmr'),
    'a manifest below home': (MAC, '/Users/you/mmr-sweeps/nightly.yaml', '/home/trader/mmr-sweeps/nightly.yaml'),
    'a second checkout beside the first': (MAC, '/Users/you/dev/mmr-verify/strategies/orb.py',
                                           '/home/trader/dev/mmr-verify/strategies/orb.py'),
    'a file in /tmp': (MAC, '/tmp/symbols.csv', '/tmp/symbols.csv'),
    'a relative path': (MAC, 'strategies/orb.py', 'strategies/orb.py'),
    'linux, in the checkout': (LINUX, '/home/you/src/mmr/strategies/orb.py', '/home/trader/mmr/strategies/orb.py'),
    'linux, below home': (LINUX, '/home/you/notes/bhp.md', '/home/trader/notes/bhp.md'),
    'linux, another user whose name begins the same': (
        LINUX, '/home/yours/src/mmr/strategies/orb.py', '/home/yours/src/mmr/strategies/orb.py'),
    'a checkout outside home': (OUTSIDE_HOME, '/opt/mmr/strategies/orb.py', '/home/trader/mmr/strategies/orb.py'),
    'a backup beside a checkout outside home': (
        OUTSIDE_HOME, '/opt/mmr.bak/strategies/orb.py', '/opt/mmr.bak/strategies/orb.py'),
    # A worktree is its own checkout; the checkout it was made from is, to it, a
    # directory below home like any other.
    'in a worktree': (WORKTREE, '/Users/you/dev/mmr/.claude/worktrees/wf_1/strategies/orb.py',
                      '/home/trader/mmr/strategies/orb.py'),
    'in the worktree beside it': (WORKTREE, '/Users/you/dev/mmr/.claude/worktrees/wf_12/strategies/orb.py',
                                  '/home/trader/dev/mmr/.claude/worktrees/wf_12/strategies/orb.py'),
    'in the checkout the worktree was made from': (
        WORKTREE, '/Users/you/dev/mmr/strategies/orb.py', '/home/trader/dev/mmr/strategies/orb.py'),
}


@pytest.mark.parametrize('case', HANDED)
def test_the_paths_a_helper_is_handed_on_the_hosts_there_are(case):
    host, argument, expected = HANDED[case]
    assert _translate(host, [argument]) == [expected]


# --------------------------------------------------------------------------- order commands carry no path

def _words_of_every_state_changing_helper(mode: str) -> dict:
    """helper name -> the `mmr` words of every command it starts in ``mode``, each
    helper called once with its required arguments and its defaults."""
    module, fake = load_helpers(mode)
    started = {}
    for name in sorted(STATE_CHANGING_HELPERS):
        function = getattr(module.MMRHelpers, name)
        required = [parameter for parameter, spec in inspect.signature(function).parameters.items()
                    if spec.default is inspect.Parameter.empty]
        already = len(fake.runs)
        asyncio.run(function(**{parameter: PLAUSIBLE_ARGUMENTS[parameter] for parameter in required}))
        started[name] = [run.cli_argv for run in fake.runs[already:]]
    return started


def test_a_state_changing_command_is_word_for_word_the_same_in_the_container_as_on_the_host():
    """Every helper that places, cancels, approves, rejects or switches something:
    the words after `python -m trader.mmr_cli` are the same in both modes. Path
    translation has nothing to rewrite in an order - whatever the root is."""
    on_the_host = _words_of_every_state_changing_helper('host')
    in_the_container = _words_of_every_state_changing_helper('container')
    assert set(on_the_host) == set(STATE_CHANGING_HELPERS) and all(on_the_host.values())
    assert in_the_container == on_the_host


# A long, and a short in Sydney.
BOOK = (Holding('F', 9599491, 100.0, primary='NYSE', price=11.37),
        Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6))
OPTION = 701234567

# An exit as an agent asks a helper for it, and the ONE order that has to reach
# trader_service's order entry for it. (What the server then makes of an order -
# the reduction it places, the opening remainder it gates - is the server's; a
# helper's part is that the order arrives.)
EXITS = {
    'the whole long is closed': (
        lambda helpers: helpers.cli('close F --yes'), SentOrder(9599491, 'F', 'SELL', 100.0, True, None)),
    'part of the long is closed': (
        lambda helpers: helpers.cli('close F --quantity 40 --yes'), SentOrder(9599491, 'F', 'SELL', 40.0, True, None)),
    'the short is covered': (
        lambda helpers: helpers.cli('close BHP --yes'), SentOrder(4036812, 'BHP', 'BUY', 340.0, True, None)),
    'a sale at the market': (
        lambda helpers: helpers.sell('F', quantity=40, market=True), SentOrder(9599491, 'F', 'SELL', 40.0, True, None)),
    'a sale at a limit, as beside a working stop': (
        lambda helpers: helpers.sell('F', quantity=100, limit_price=11.9),
        SentOrder(9599491, 'F', 'SELL', 100.0, False, 11.9)),
    'a sale of more than is held (the server splits it)': (
        lambda helpers: helpers.sell('F', quantity=150, market=True), SentOrder(9599491, 'F', 'SELL', 150.0, True, None)),
    'a buy that covers the short': (
        lambda helpers: helpers.buy('BHP', quantity=340, market=True, exchange='ASX', currency='AUD'),
        SentOrder(4036812, 'BHP', 'BUY', 340.0, True, None)),
    'an option is sold': (
        lambda helpers: helpers.sell_option('AAPL', '2027-01-15', 250.0, 'C', 5, market=True),
        SentOrder(OPTION, 'AAPL', 'SELL', 5.0, True, None)),
}

# Not orders, and exits all the same: what has to reach trader_service is the call.
CANCELS = {
    'one order is cancelled': (lambda helpers: helpers.cancel(1088), 'cancel_order'),
    'every order is cancelled': (lambda helpers: helpers.cancel_all(), 'cancel_all'),
}


def _session(mode: str, ask, load=load_helpers, child=InProcessMmr) -> tuple:
    """One agent session in ``mode`` on an account that holds BOOK: the helper's
    command is run by the real CLI and the real SDK. Returns trader_service as it
    was asked, and the words of each command the helper started. ``load`` is where
    the helper module comes from: the checkout's file, unless a test says a copy.
    ``child`` makes, from the SDK, what answers for the command a helper starts."""
    module, fake = load(mode)
    rpc = AccountRpc(BOOK)
    sdk = sdk_over(rpc)
    listed = {holding.symbol: holding for holding in BOOK}

    def resolve(asked, sec_type='STK', exchange='', currency=''):
        held = listed[str(asked)]
        return Contract(conId=held.con_id, symbol=held.symbol, secType=sec_type, exchange=exchange or 'SMART',
                        primaryExchange=held.primary, currency=currency or held.currency)

    sdk._resolve_contract = resolve
    sdk._resolve_option_contract = lambda symbol, expiration, strike, right: Contract(
        conId=OPTION, symbol=str(symbol), secType='OPT', exchange='SMART', currency='USD',
        lastTradeDateOrContractMonth=str(expiration).replace('-', ''), strike=float(strike), right=str(right),
        multiplier='100')
    fake.respond = child(sdk)
    asyncio.run(ask(module.MMRHelpers))
    return rpc, [run.cli_argv for run in fake.runs]


@pytest.mark.parametrize('exit_', EXITS)
def test_an_exit_an_agent_asks_for_reaches_the_order_entry_as_the_same_one_order_in_both_modes(exit_):
    """Each exit, from the host and through the container: one order at the order
    entry - that instrument, the reducing side, that size and price type - and the
    command that carried it is the same words."""
    ask, order = EXITS[exit_]
    (on_the_host, host_words), (in_the_container, container_words) = _session('host', ask), _session('container', ask)
    assert on_the_host.orders == [order]
    assert in_the_container.orders == [order]
    assert container_words == host_words and len(host_words) == 1


@pytest.mark.parametrize('cancel', CANCELS)
def test_a_cancel_an_agent_asks_for_reaches_trader_service_in_both_modes(cancel):
    ask, call = CANCELS[cancel]
    (on_the_host, host_words), (in_the_container, container_words) = _session('host', ask), _session('container', ask)
    assert on_the_host.more_than_reads == [call]
    assert in_the_container.more_than_reads == [call]
    assert [(made.args, made.kwargs) for made in in_the_container.made(call)] == [
        (made.args, made.kwargs) for made in on_the_host.made(call)]
    assert container_words == host_words and len(host_words) == 1


# --------------------------------------------------------------------------- a helper file that is not where the repository keeps it

# The root is computed while the module is being IMPORTED, from where the file
# is - and a helper file is not always where the repository keeps it. A copy of
# the ONE file lies in /opt or in a home directory; a skill directory is copied
# somewhere else; a checkout still has a copy where the skill was until it moved
# under skills/. Before the repair each of them had three directories up for a
# root, whatever that was, and where the environment found from there - the
# project `uv` walks up to, or the one that is active - has `trader`, its
# helpers ran: an agent could get out of a position through such a copy.
#
# Three cuts of the repair took that away, and each was found by asking for a
# `close`:
#
# * `parents[3]` raises IndexError for a file with fewer than four directories
#   above it (/opt/mmr_helpers.py, ~/mmr_helpers.py): the import failed, no
#   helper existed and nothing could be sent. (Review, through the real stack,
#   with 100 held and a stop working: before the repair `close` asked of such a
#   copy cancelled the stop and sent SELL 100 at the market.)
# * Four directories up WHEREVER the file is: for a copy two directories below a
#   checkout's root - where this file was until cd9549b,
#   <repo>/mmr-skill/scripts/ - that is the directory ABOVE the checkout. `uv
#   run --project <above>` finds no project, and with no environment active the
#   CLI does not start ("No module named 'trader'", measured with uv itself),
#   where three directories up was the checkout and the CLI ran.
# * Four directories up wherever THAT is a repository: the directory above a
#   checkout can be a checkout too - a second one kept directly inside the
#   first. For a copy two directories below the INNER root the root moved to the
#   outer checkout. (Second review, through the real stack, only the inner
#   checkout with an environment: before the repair `close` cancelled the stop
#   and sent SELL 100 at the market; with that cut `uv run --project <outer>`
#   set about making an environment for the outer checkout - "No module named
#   'rich'" - and nothing was sent.)
#
# So the rule is about what `uv` runs: the root is the fourth directory up only
# where uv, pointed at the third - the command before the repair - already ran
# the fourth one's project. That is where the fourth IS the repository (it holds
# the project file and the CLI) and the third is no project of its own: it holds
# no pyproject.toml. Where it does, uv used that file and looked no further
# (measured with uv 0.13.14 on stand-in directories: whatever the file contains;
# and a `.python-version` or `uv.toml` in the directory uv is pointed at is not
# read when the project file is further up). Everywhere else the root is what
# it was, three directories up. Either way a copy runs the project it always
# ran. The tests above hold the first part in this checkout; these hold the
# rest, and the line between them.

_copies = itertools.count()


@functools.lru_cache(maxsize=None)
def _the_helper_files_program():
    return compile(HELPERS_PATH.read_text(), str(HELPERS_PATH), 'exec')


def _a_copy_at(place, mode: str = 'host'):
    """The helper file's source run as the module of a file at ``place`` - what
    importing a copy from there does - with the harness's stand-ins where
    ``load_helpers`` puts them. Nothing is written to ``place``, and nothing is
    started. Returns ``(module, FakeSubprocess)``."""
    module = types.ModuleType(f'mmr_helpers_copied_{next(_copies)}')
    module.__file__ = str(place)
    with sealed():                                       # the module's own top-level code runs here
        exec(_the_helper_files_program(), module.__dict__)
    module._DB_MARKER = NO_SUCH_MARKER
    module._exec_mode_cache = mode
    module._exec_mode_host_fallback_at = None
    fake = FakeSubprocess()
    module.subprocess = fake
    return module, fake


# A copy in no repository at all: (the file, the directories above it, its root).
# The directories do not exist - `resolve()` leaves such a path as it is written
# on any machine - and nothing is written there. The first four have fewer than
# four directories above them: one directory down is /opt/mmr_helpers.py, two
# down is ~/mmr_helpers.py.
_NOWHERE = '/no-such-directory-for-a-copied-helper'
COPIES = {
    'at the top of the filesystem': ('/mmr_helpers.py', 1, '/'),
    'one directory down': (_NOWHERE + '/mmr_helpers.py', 2, '/'),
    'two directories down': (_NOWHERE + '/you/mmr_helpers.py', 3, '/'),
    'a skill directory at the top': ('/mmr-skill/scripts/mmr_helpers.py', 3, '/'),
    'a skill directory one directory down': (_NOWHERE + '/mmr-skill/scripts/mmr_helpers.py', 4, _NOWHERE),
    'a copied skills tree': (_NOWHERE + '/skills/mmr-skill/scripts/mmr_helpers.py', 5, _NOWHERE + '/skills'),
    'a copied skills tree below a home directory': (
        _NOWHERE + '/you/.agent/skills/mmr-skill/scripts/mmr_helpers.py', 7, _NOWHERE + '/you/.agent/skills'),
}
SHALLOW = [copy for copy, (_, above, _) in COPIES.items() if above < 4]


@pytest.mark.parametrize('copy', COPIES)
def test_a_copy_in_no_repository_imports_and_has_the_root_it_always_had(copy):
    """Loading the file raises nothing, however few directories there are above it,
    and the root is three directories up - the expression the helper had before
    the repair - which for a file that is not that deep is the top of the
    filesystem."""
    place, above, root = COPIES[copy]
    assert len(Path(place).resolve().parents) == above           # this machine reads the place as the table does
    module, _ = _a_copy_at(place)
    assert module._MMR_ROOT == root == str(Path(place).parent.parent.parent)
    assert module._UV_PREFIX == ['uv', 'run', '--project', root]
    assert module._STARTED_IN == root


def test_the_shallow_copies_are_the_ones_an_index_into_the_directories_above_cannot_serve():
    """The table's own claim, so that the tests below are about the right copies:
    `parents[3]` exists from four directories on, and not before."""
    for copy, (place, _, _) in COPIES.items():
        directories = Path(place).resolve().parents
        if copy in SHALLOW:
            with pytest.raises(IndexError):
                directories[3]
        else:
            assert directories[3]
    assert len(SHALLOW) == 4


def _a_repository_at(directory: Path) -> Path:
    """Make ``directory`` a repository as far as a helper file can tell: it holds
    the project file `uv` is pointed at and the CLI every helper starts."""
    (directory / 'trader').mkdir(parents=True)
    (directory / 'pyproject.toml').write_text('[project]\nname = "mmr"\n')
    (directory / 'trader' / 'mmr_cli.py').write_text('')
    return directory.resolve()


@pytest.fixture
def checkout(tmp_path):
    """A checkout: a directory that is a repository as far as a helper file can
    tell."""
    return _a_repository_at(tmp_path / 'checkout')


@pytest.fixture
def inner(checkout):
    """A second checkout kept directly inside the first, which is then the OUTER
    one: a worktree made in the repository's own directory, a clone to try
    something in."""
    return _a_repository_at(checkout / 'inner')


# Where a helper file may lie in a checkout: (its directory, the root it has),
# both as seen from the checkout's root.
IN_A_CHECKOUT = {
    'where the repository keeps it': ('skills/mmr-skill/scripts', '.'),
    'in another skill directory': ('skills/mmr-loop-skill/scripts', '.'),
    'three directories down, anywhere': ('a/b/c', '.'),
    'where it was until the skills moved': ('mmr-skill/scripts', '.'),
    'two directories down, anywhere': ('scratch/x', '.'),
    'one directory down': ('scratch', '..'),
    'at the root of the checkout': ('.', '../..'),
    'four directories down': ('a/b/c/d', 'a/b'),
}


def _in(checkout, relative: str) -> str:
    return os.path.normpath(checkout / relative)


@pytest.mark.parametrize('where', IN_A_CHECKOUT)
def test_where_a_helper_file_lies_in_a_checkout_and_what_its_root_is(checkout, where):
    """Three directories below the checkout's root - where the repository keeps the
    file - the root is the checkout: the fourth directory up, and it is a
    repository. From anywhere else in the checkout the fourth directory up is
    not one, and the root is three directories up, as it always was: the
    checkout itself for a copy two directories down, which is where this file
    was until cd9549b."""
    directory, root = IN_A_CHECKOUT[where]
    module, _ = _a_copy_at(_in(checkout, directory + '/mmr_helpers.py'))
    assert module._MMR_ROOT == _in(checkout, root)
    assert module._UV_PREFIX == ['uv', 'run', '--project', _in(checkout, root)]


# Where a helper file may lie in a checkout that is kept directly INSIDE another
# one: (its directory, the root it has), both as seen from the OUTER checkout's
# root. Before the repair each of these ran the inner checkout's project: three
# directories up is the inner checkout, or - for the first and the last - a
# directory in it from which uv walked up to the inner project file. For the
# two in the middle the fourth directory up is the OUTER checkout, and it is a
# repository.
IN_THE_INNER_CHECKOUT = {
    'where the inner checkout keeps it': ('inner/skills/mmr-skill/scripts', 'inner'),
    'where it was until the skills moved, in the inner checkout': ('inner/mmr-skill/scripts', 'inner'),
    'two directories down in the inner checkout, anywhere': ('inner/scratch/x', 'inner'),
    'three directories down in the inner checkout, anywhere': ('inner/a/b/c', 'inner'),
}


@pytest.mark.parametrize('where', IN_THE_INNER_CHECKOUT)
def test_a_helper_file_in_a_checkout_inside_a_checkout_belongs_to_the_inner_one(checkout, inner, where):
    """The inner checkout is the root from everywhere in it that a root is taken
    from - never the outer one, which is another tree and may have no
    environment at all."""
    directory, root = IN_THE_INNER_CHECKOUT[where]
    module, _ = _a_copy_at(_in(checkout, directory + '/mmr_helpers.py'))
    assert module._MMR_ROOT == _in(checkout, root) == str(inner)
    assert module._UV_PREFIX == ['uv', 'run', '--project', str(inner)]


# What the THIRD directory up holds, for a file three directories below a
# checkout's root (`tools/agent/bin`), and the root the file then has (a name
# that ends in `/` is a directory). With a project file of its own, `tools/` is
# what uv ran when it was pointed there - the repository's project was never
# reached - so the root stays `tools/`.
THE_THIRD_DIRECTORY_UP = {
    'nothing': ((), '.'),
    'the CLI and no project file': (('trader/mmr_cli.py',), '.'),
    'a directory of the project file\'s name': (('pyproject.toml/',), '.'),
    'a project file - another project kept in the repository': (('pyproject.toml',), 'tools'),
    'a project file and the CLI - a checkout': (('pyproject.toml', 'trader/mmr_cli.py'), 'tools'),
}


def _put(directory: Path, names) -> None:
    for name in names:
        if name.endswith('/'):
            (directory / name).mkdir(parents=True)
        else:
            (directory / name).parent.mkdir(parents=True, exist_ok=True)
            (directory / name).write_text('')


@pytest.mark.parametrize('holds', THE_THIRD_DIRECTORY_UP)
def test_three_directories_below_a_checkout_the_root_is_the_checkout_unless_the_third_up_is_a_project(
        checkout, holds):
    names, root = THE_THIRD_DIRECTORY_UP[holds]
    (checkout / 'tools').mkdir()
    _put(checkout / 'tools', names)
    module, _ = _a_copy_at(checkout / 'tools' / 'agent' / 'bin' / 'mmr_helpers.py')
    assert module._MMR_ROOT == _in(checkout, root)
    assert module._UV_PREFIX == ['uv', 'run', '--project', _in(checkout, root)]


def _the_project_file_uv_finds(pointed_at) -> Path | None:
    """The project file `uv run --project <pointed_at>` uses: the nearest
    pyproject.toml, in that directory or above it. (Measured with uv 0.13.14 on
    stand-in directories: it stops at the first file of that name whatever is in
    it, and a `.python-version` or `uv.toml` beside the directory it is pointed
    at is not read when the project file is further up.)"""
    directory = Path(pointed_at)
    for candidate in (directory, *directory.parents):
        if (candidate / 'pyproject.toml').is_file():
            return candidate / 'pyproject.toml'
    return None


# What a directory above a helper file may hold, as far as the root and uv can
# tell.
_holds = st.sampled_from([(), ('pyproject.toml',), ('pyproject.toml', 'trader/mmr_cli.py'), ('trader/mmr_cli.py',)])


@settings(max_examples=150, deadline=None)
@given(above=st.lists(st.tuples(st.sampled_from(['a', 'b', 'skills', 'mmr-skill', 'scripts']), _holds), max_size=6),
       top=_holds)
def test_wherever_the_file_lies_uv_runs_the_project_it_ran_before_the_repair(tmp_path_factory, above, top):
    """The rule, for ANY layout: a chain of directories down to the helper file,
    each holding a project file, the CLI, both or neither. Whatever the root
    comes out as, the project file uv finds from it is the one it found from
    three directories up - which is where uv was pointed until the repair. So on
    the host a copy, and the repository's own file, run the environment they
    always ran. (Each cut of the repair that lost an exit fails this: four
    directories up for a file two below a checkout, and the outer checkout for
    a file two below an inner one.)"""
    scratch = tmp_path_factory.mktemp('layout').resolve()
    _put(scratch, top)
    directory = scratch
    for name, holds in above:
        directory = directory / name
        directory.mkdir()
        _put(directory, holds)
    module, _ = _a_copy_at(directory / 'mmr_helpers.py')
    before = directory.parent.parent
    assert _the_project_file_uv_finds(module._MMR_ROOT) == _the_project_file_uv_finds(before)


# What the fourth directory up holds when it is NOT the repository (a name that
# ends in `/` is a directory).
NOT_A_REPOSITORY = {
    'nothing': (),
    'a project file and no CLI - another project': ('pyproject.toml',),
    'a project file and a trader package without the CLI': ('pyproject.toml', 'trader/__init__.py'),
    'the CLI and no project file': ('trader/mmr_cli.py',),
    'directories of those two names': ('pyproject.toml/', 'trader/mmr_cli.py/'),
}


@pytest.mark.parametrize('holds', NOT_A_REPOSITORY)
def test_a_skills_tree_in_a_directory_that_is_not_the_repository_has_the_root_it_always_had(tmp_path, holds):
    """A copied `skills/mmr-skill/scripts/` in a directory that has only one of the
    two files, or neither, or something else under their names: the fourth
    directory up is not the repository, and the root is `<directory>/skills`."""
    tree = tmp_path / 'elsewhere'
    tree.mkdir()
    for name in NOT_A_REPOSITORY[holds]:
        if name.endswith('/'):
            (tree / name).mkdir(parents=True)
        else:
            (tree / name).parent.mkdir(parents=True, exist_ok=True)
            (tree / name).write_text('')
    tree = tree.resolve()
    module, _ = _a_copy_at(tree / 'skills' / 'mmr-skill' / 'scripts' / 'mmr_helpers.py')
    assert module._MMR_ROOT == str(tree / 'skills')


def test_a_directory_that_cannot_be_looked_into_is_not_known_to_be_the_repository(checkout):
    """Whether the fourth directory up is the repository is asked of the filesystem
    while the module is imported, so the asking may not raise either. A checkout
    whose root cannot be searched (EACCES, which `Path.is_file()` raises on) is
    not known to be one: nothing is raised, and the root is three directories
    up."""
    if os.geteuid() == 0:
        pytest.skip('the superuser can look into any directory')
    checkout.chmod(0)
    try:
        module, _ = _a_copy_at(checkout / 'skills' / 'mmr-skill' / 'scripts' / 'mmr_helpers.py')
    finally:
        checkout.chmod(0o700)
    assert module._MMR_ROOT == str(checkout / 'skills')


# The copies an exit was lost through - the shallow ones; the one that is where
# this file was until the skills moved, and one more of its kind; and the same
# two in a checkout that lies inside a checkout.
LOST_THROUGH = [*SHALLOW, 'where it was until the skills moved', 'two directories down, anywhere',
                'where it was until the skills moved, in the inner checkout',
                'two directories down in the inner checkout, anywhere']


def _place_and_root(copy: str, checkout) -> tuple:
    """(the helper file, its root) of a copy named in COPIES, IN_A_CHECKOUT or
    IN_THE_INNER_CHECKOUT - the last two below ``checkout``."""
    if copy in COPIES:
        place, _, root = COPIES[copy]
        return place, root
    directory, root = {**IN_A_CHECKOUT, **IN_THE_INNER_CHECKOUT}[copy]
    return _in(checkout, directory + '/mmr_helpers.py'), _in(checkout, root)


# What an agent asks of a helper to get out of a position or to take an order
# back - through every way a helper has of starting a command: _invoke, and the
# liquidation helper, which calls subprocess.run itself.
WAYS_OUT = {**{name: ask for name, (ask, _) in EXITS.items()}, **{name: ask for name, (ask, _) in CANCELS.items()},
            'every position is closed': lambda helpers: helpers.close_all_positions()}


@pytest.mark.parametrize('copy', LOST_THROUGH)
def test_close_asked_of_such_a_copy_is_the_command_it_was_before_the_repair(checkout, inner, copy):
    """The request of record, written out: `uv run --project <three directories
    up>`, started there. That is `/` for a shallow copy - `uv` finds no project
    and uses the environment that is active - the checkout for a copy two
    directories below its root, and the INNER checkout for one two below the
    root of a checkout that lies inside a checkout."""
    place, root = _place_and_root(copy, checkout)
    assert root == str(Path(place).parent.parent.parent)
    module, fake = _a_copy_at(place, 'host')
    asyncio.run(module.MMRHelpers.cli('close F --yes'))
    (run,) = fake.runs
    assert run.argv == ['uv', 'run', '--project', root, 'python', '-m', 'trader.mmr_cli', 'close', 'F', '--yes']
    assert run.kwargs['cwd'] == root


@pytest.mark.parametrize('where', [*IN_A_CHECKOUT, *IN_THE_INNER_CHECKOUT])
def test_close_from_anywhere_in_a_checkout_is_started_three_directories_up_under_uv_pointed_at_the_root(
        checkout, inner, where):
    """Every place of the two tables, the ones whose root is the fourth directory
    up included (where a checkout keeps the file, the outer one and the inner
    one): `close` is `uv run --project <root>`, and it is started three
    directories up from the file - where it was started before the repair."""
    place, root = _place_and_root(where, checkout)
    module, fake = _a_copy_at(place, 'host')
    asyncio.run(module.MMRHelpers.cli('close F --yes'))
    (run,) = fake.runs
    assert run.argv == ['uv', 'run', '--project', root, 'python', '-m', 'trader.mmr_cli', 'close', 'F', '--yes']
    assert run.kwargs['cwd'] == str(Path(place).parent.parent.parent)


@pytest.mark.parametrize('way_out', WAYS_OUT)
@pytest.mark.parametrize('copy', LOST_THROUGH)
def test_on_the_host_such_a_copy_starts_the_repositorys_command_from_three_directories_up(
        checkout, inner, copy, way_out):
    """Host mode, every way out: the command is the one the repository's own file
    starts - the same words, stdin, budget and environment - with three
    directories up from the copy in the two places a directory stands in: the
    project `uv` is given and the directory the command is started in."""
    place, root = _place_and_root(copy, checkout)
    in_the_repository, theirs = load_helpers('host')
    copied, mine = _a_copy_at(place, 'host')
    asyncio.run(WAYS_OUT[way_out](in_the_repository.MMRHelpers))
    asyncio.run(WAYS_OUT[way_out](copied.MMRHelpers))
    assert len(mine.runs) == len(theirs.runs) >= 1
    for run, reference in zip(mine.runs, theirs.runs):
        assert reference.argv[:4] == ['uv', 'run', '--project', str(REPO)]
        assert reference.kwargs['cwd'] == str(STARTED_IN)
        assert run.argv == ['uv', 'run', '--project', root] + reference.argv[4:]
        assert run.kwargs == {**reference.kwargs, 'cwd': root}


@pytest.mark.parametrize('way_out', WAYS_OUT)
@pytest.mark.parametrize('copy', LOST_THROUGH)
def test_in_container_mode_such_a_copy_starts_the_repositorys_docker_command(checkout, inner, copy, way_out):
    """Container mode, every way out: the docker command line names no directory of
    the host, so it is the repository's word for word - `-w /home/trader/mmr`
    included. (Before the repair a SHALLOW copy reached the container only
    through the helpers that start their command themselves, the liquidation
    helper among them. A command that goes through _invoke did not run: with
    the top of the filesystem for a root every argument that began with `/`
    "was in the repository", docker's own `-w` too, and docker was told to work
    in /home/trader/mmrhome/trader/mmr. On a path boundary only `/` itself is
    that root.)"""
    place, root = _place_and_root(copy, checkout)
    in_the_repository, theirs = load_helpers('container')
    copied, mine = _a_copy_at(place, 'container')
    asyncio.run(WAYS_OUT[way_out](in_the_repository.MMRHelpers))
    asyncio.run(WAYS_OUT[way_out](copied.MMRHelpers))
    assert len(mine.runs) == len(theirs.runs) >= 1
    for run, reference in zip(mine.runs, theirs.runs):
        assert run.argv[:5] == ['docker', 'exec', '-i', '-w', CONTAINER_ROOT]
        assert run.argv == reference.argv
        assert run.kwargs == {**reference.kwargs, 'cwd': root}


@pytest.mark.parametrize('exit_', EXITS)
@pytest.mark.parametrize('copy', LOST_THROUGH)
def test_an_exit_asked_of_such_a_copy_reaches_the_order_entry_in_both_modes(checkout, inner, copy, exit_):
    """The exits of the table above, asked of a copy that is not where the
    repository keeps the file: the command it starts is run by the real CLI and
    the real SDK, and the one order arrives at trader_service's order entry -
    from the host and through the container."""
    ask, order = EXITS[exit_]
    load = functools.partial(_a_copy_at, _place_and_root(copy, checkout)[0])
    (on_the_host, host_words), (in_the_container, container_words) = (
        _session('host', ask, load), _session('container', ask, load))
    assert on_the_host.orders == [order]
    assert in_the_container.orders == [order]
    assert container_words == host_words and len(host_words) == 1


@pytest.mark.parametrize('cancel', CANCELS)
@pytest.mark.parametrize('copy', LOST_THROUGH)
def test_a_cancel_asked_of_such_a_copy_reaches_trader_service_in_both_modes(checkout, inner, copy, cancel):
    ask, call = CANCELS[cancel]
    load = functools.partial(_a_copy_at, _place_and_root(copy, checkout)[0])
    (on_the_host, host_words), (in_the_container, container_words) = (
        _session('host', ask, load), _session('container', ask, load))
    assert on_the_host.more_than_reads == [call]
    assert in_the_container.more_than_reads == [call]
    assert container_words == host_words and len(host_words) == 1


# --------------------------------------------------------------------------- docker's own words

# In container mode a command is `docker exec -i -w /home/trader/mmr -e ...
# <container>` and then the command itself. The words up to and including the
# container's name are DOCKER's: the helper writes them, nobody hands them to it,
# and `-w /home/trader/mmr` names the CONTAINER's checkout. They are not arguments
# of the host, so path translation is not for them - only for what follows the
# container's name.
#
# _invoke ran the WHOLE line through _translate_paths, docker's words too. In a
# checkout nobody met that while the root was <repo>/skills. With the repository
# for a root - the repair of BUG-102 - the `-w` word was itself "a path in the
# checkout" on a host whose checkout is the directory above the container's:
#
#   checkout /home/trader     docker exec -i -w /home/trader/mmr/mmr ...
#   checkout /home            docker exec -i -w /home/trader/mmr/trader/mmr ...
#
# and docker starts nothing in a directory the container does not have. Every
# command that goes through _invoke ended there - `close`, `sell`, `buy`,
# `cancel`, `cancel-all`, `protect`, `to-market`, `approve` - where before that
# repair the same commands ran. (Third review of the unit, through the real
# stack, 100 held and a stop working: before the repair `close` cancelled the
# stop and sent SELL 100 at the market and `cancel-all` cancelled; with the
# repository for a root nothing was sent, nothing was cancelled and the stop
# stayed.)
#
# So docker's own words are not translated - on ANY host, which is more than
# putting back what the repair took. The same translation had always rewritten
# docker's `-w` wherever the old root (three directories up from the helper
# file, matched without a path boundary) or the home directory was the beginning
# of the text /home/trader/mmr:
#
#   a home directory of /home                       -w /home/trader/trader/mmr
#   a helper file three directories below           -w /home/trader/mmr/mmr
#     /home/trader - below /home - below `/`           /home/trader/mmr/trader/mmr
#                                                       /home/trader/mmrhome/trader/mmr
#
# and there docker refused every command that goes through _invoke before the
# repair as well, an open like an exit. Now those commands reach the container's
# CLI - as the two helpers that start docker themselves always did from the same
# hosts (close_all_positions, universe_delete: never translated), and as every
# command of such a host does in host mode. (Through the same stack, with the
# home directory above the container's: before the repair `close`, `cancel-all`
# and an opening `buy` started nothing; now the stop is cancelled and SELL 100
# sent, the cancel arrives, and the BUY is sent - past the server's gates, which
# are what they are for every other host.) Each test below says what the helper
# did before the repair of BUG-102 (f9255e8) in the state it is about.


def _as_docker_reads_it(argv) -> SimpleNamespace:
    """A `docker exec` line read the way docker reads it: its options first - `-i`
    alone, `-w` and `-e` each with a value - then the container, then the command
    that is run in it. (Read from the line, not with the helper's own idea of
    where docker's words end.)"""
    assert list(argv[:2]) == ['docker', 'exec'], argv
    at, directory, variables = 2, None, []
    while argv[at].startswith('-'):
        option = argv[at]
        assert option in ('-i', '-w', '-e'), f'an option no helper hands docker: {option!r} in {argv}'
        if option == '-w':
            directory = argv[at + 1]
        elif option == '-e':
            variables.append(argv[at + 1])
        at += 1 if option == '-i' else 2
    return SimpleNamespace(directory=directory, variables=variables, container=argv[at], command=list(argv[at + 1:]))


# What docker says for a working directory the container does not have, with exit
# status 126. (The words the third review's stand-in for docker had; docker itself
# is never started by a test, so they are docker's as far as they were copied.)
_NO_SUCH_DIRECTORY = ('OCI runtime exec failed: exec failed: unable to start container process: chdir to cwd '
                      '("{}") set in config.json failed: no such file or directory: unknown\n')


class _TheContainerHasOneCheckout:
    """What answers for a `docker exec` a helper starts: docker, as far as the
    directory goes - the container has ONE checkout, /home/trader/mmr, and told to
    work anywhere else docker starts nothing - and then the real CLI and the real
    SDK, as in every other session of this file."""

    def __init__(self, sdk):
        self._in_the_container = InProcessMmr(sdk)

    def __call__(self, run):
        asked = _as_docker_reads_it(run.argv)
        if asked.directory != CONTAINER_ROOT:
            return subprocess.CompletedProcess(run.argv, 126, stdout='',
                                               stderr=_NO_SUCH_DIRECTORY.format(asked.directory))
        return self._in_the_container(run)


def _told_to_work_in(directory: str, mode: str):
    """The repository's own helper file, made to tell docker to work in
    ``directory``."""
    module, fake = load_helpers(mode)
    module._CONTAINER_ROOT = directory
    return module, fake


@pytest.mark.parametrize('directory,arrives', [
    (CONTAINER_ROOT, True),
    (CONTAINER_ROOT + '/mmr', False),                      # what a checkout at /home/trader made of it
    (CONTAINER_ROOT + '/trader/mmr', False),               # a checkout at /home
    (CONTAINER_HOME + '/trader/mmr', False),               # a home directory of /home
    (CONTAINER_HOME, False),
])
def test_docker_starts_nothing_in_a_directory_the_container_does_not_have(directory, arrives):
    """The instrument of the tests below, held to what it stands for: told to work
    in the container's checkout the command is run - `close` is one order at the
    order entry - and told to work anywhere else nothing is run and trader_service
    is asked for nothing, not even for the position. (The same on f9255e8: this is
    about the stand-in for docker, and the directory is put there by hand.)"""
    ask, order = EXITS['the whole long is closed']
    asked, words = _session('container', ask, functools.partial(_told_to_work_in, directory),
                            child=_TheContainerHasOneCheckout)
    assert words == [['close', 'F', '--yes']]
    assert asked.orders == ([order] if arrives else [])
    assert bool(asked.calls) == arrives


@contextlib.contextmanager
def _the_filesystem_of_a_host_whose_checkout_is(checkout: str):
    """The two questions the helper module asks the filesystem while it is imported,
    answered as a host with a checkout at ``checkout`` answers them: that directory
    holds the project file and the CLI, and a path is where it is written. (On the
    machine a test runs on /home may be a link - it is on macOS - and /home/trader
    would resolve to another directory.)"""
    is_file = os.path.isfile
    repository = {os.path.join(checkout, 'pyproject.toml'), os.path.join(checkout, 'trader', 'mmr_cli.py')}
    with mock.patch.object(os.path, 'isfile', lambda path: os.fspath(path) in repository or is_file(path)), \
            mock.patch.object(os.path, 'realpath', lambda path, **_: os.fspath(path)):
        yield


def _on_a_host(checkout: str, home: str, mode: str = 'container'):
    """The helper file where a checkout at ``checkout`` keeps it, imported on a host
    whose home directory is ``home`` - the root is whatever the module makes of
    that place. Nothing is written there and nothing is started. Returns
    ``(module, FakeSubprocess)``."""
    with _the_filesystem_of_a_host_whose_checkout_is(checkout):
        module, fake = _a_copy_at(os.path.join(checkout, 'skills', 'mmr-skill', 'scripts', 'mmr_helpers.py'), mode)
    module.Path = SimpleNamespace(home=lambda: home)             # _translate_paths asks only for str(Path.home())
    return module, fake


# Hosts whose own directories are the container's two, or lie above or below
# them: (checkout, home directory).
LAID_OUT_LIKE_THE_CONTAINER = {
    'a checkout at /home/trader, the home of its user': ('/home/trader', '/home/trader'),
    'a checkout at /home/trader, operated by root': ('/home/trader', '/root'),
    'a checkout at /home, operated by trader': ('/home', '/home/trader'),
    'a checkout at /home, operated by root': ('/home', '/root'),
    'a home directory of /home, the checkout outside it': ('/opt/mmr', '/home'),
    'a home directory of /home, the checkout below it': ('/home/dev/mmr', '/home'),
    'the layout of the container itself': ('/home/trader/mmr', '/home/trader'),
    'a checkout below the checkout of the container': ('/home/trader/mmr/dev/mmr', '/home/trader'),
    'a checkout at the top of the filesystem': ('/', '/root'),
    'an ordinary host': ('/home/you/dev/mmr', '/home/you'),
}

# The directory docker was told to work in on each of them while the WHOLE line
# was translated: (with the repository for a root - f43ce33, the unit as it was
# reviewed; with <checkout>/skills for a root - f9255e8, before the repair of
# BUG-102). Anything but the container's checkout is a command docker refused.
TOLD_TO_WORK_IN = {
    'a checkout at /home/trader, the home of its user': (CONTAINER_ROOT + '/mmr', CONTAINER_ROOT),
    'a checkout at /home/trader, operated by root': (CONTAINER_ROOT + '/mmr', CONTAINER_ROOT),
    'a checkout at /home, operated by trader': (CONTAINER_ROOT + '/trader/mmr', CONTAINER_ROOT),
    'a checkout at /home, operated by root': (CONTAINER_ROOT + '/trader/mmr', CONTAINER_ROOT),
    'a home directory of /home, the checkout outside it': (CONTAINER_HOME + '/trader/mmr',) * 2,
    'a home directory of /home, the checkout below it': (CONTAINER_HOME + '/trader/mmr',) * 2,
    'the layout of the container itself': (CONTAINER_ROOT, CONTAINER_ROOT),
    'a checkout below the checkout of the container': (CONTAINER_ROOT, CONTAINER_ROOT),
    'a checkout at the top of the filesystem': (CONTAINER_ROOT, CONTAINER_ROOT),
    'an ordinary host': (CONTAINER_ROOT, CONTAINER_ROOT),
}


@pytest.mark.parametrize('host', LAID_OUT_LIKE_THE_CONTAINER)
def test_on_such_a_host_the_root_is_the_checkout(host):
    """The table's own claim, so that the tests below are about the hosts it names:
    the helper file where such a checkout keeps it has the checkout for a root.
    (On f9255e8 the root was <checkout>/skills on every one of them.)"""
    checkout, _ = LAID_OUT_LIKE_THE_CONTAINER[host]
    module, _ = _on_a_host(checkout, 'not asked')
    assert module._MMR_ROOT == checkout
    assert module._STARTED_IN == os.path.join(checkout, 'skills')


@pytest.mark.parametrize('host', LAID_OUT_LIKE_THE_CONTAINER)
def test_what_translating_the_whole_line_told_docker_on_such_a_host(host):
    """Why docker's words are kept out of the translation, host by host:
    _translate_paths asked what it makes of the words _py_prefix() built - which is
    what _invoke handed docker until 2026-12-14 - with the repository for a root,
    and with the root there was before the repair of BUG-102. On a checkout at
    /home/trader or at /home the repair itself moved docker out of the
    container's checkout; with a home directory of /home docker was out of it
    before the repair as well.

    (The second column is what f9255e8's helper file told docker on these hosts,
    measured there: its rule had no path boundary, which is all the same for a
    root of <checkout>/skills - that is the beginning of no word of docker's.)"""
    assert TOLD_TO_WORK_IN.keys() == LAID_OUT_LIKE_THE_CONTAINER.keys()
    checkout, home = LAID_OUT_LIKE_THE_CONTAINER[host]
    with_the_repository_for_a_root, before_the_repair = TOLD_TO_WORK_IN[host]
    module, _ = _on_a_host(checkout, home)
    built = module._py_prefix()
    assert _as_docker_reads_it(built).directory == CONTAINER_ROOT
    assert _as_docker_reads_it(module._translate_paths(built)).directory == with_the_repository_for_a_root
    module._MMR_ROOT = os.path.join(checkout, 'skills')
    assert _as_docker_reads_it(module._translate_paths(built)).directory == before_the_repair


# The ways out of the table above, and the three other commands the third review
# named as lost: none is an order by itself, each is on the way of an exit - a
# stop put under a position, a working limit sent to the market, a reviewed
# proposal approved.
EVERY_WAY_OUT = {**WAYS_OUT,
                 'a stop is put under the long': lambda helpers: helpers.cli('protect F --stop 9'),
                 'a working order is sent to the market': lambda helpers: helpers.cli('to-market 1088'),
                 'a proposal is approved': lambda helpers: helpers.approve(42)}


@functools.lru_cache(maxsize=None)
def _the_words_after_dockers(way_out: str) -> tuple:
    """What follows docker's own words in each line ``way_out`` starts: the command
    itself, asked of the repository's own file on the machine a test runs on."""
    module, fake = load_helpers('container')
    asyncio.run(EVERY_WAY_OUT[way_out](module.MMRHelpers))
    return tuple(tuple(run.argv[len(module._py_prefix()):]) for run in fake.runs)


def test_the_command_after_dockers_words_is_the_one_the_host_starts():
    """What the tests below compare with, held to the host's own command: after
    docker's words stands `python -m trader.mmr_cli` and the words the same
    helper hands `uv run` on the host - for every way out, a path in none of
    them. (The same on f9255e8.)"""
    for way_out, ask in EVERY_WAY_OUT.items():
        module, fake = load_helpers('host')
        asyncio.run(ask(module.MMRHelpers))
        on_the_host = tuple(tuple(run.argv[len(module._py_prefix()):]) for run in fake.runs)
        assert _the_words_after_dockers(way_out) == on_the_host and len(on_the_host) >= 1
        assert all(words[:3] == ('python', '-m', 'trader.mmr_cli') for words in on_the_host)
        assert not any(word.startswith('/') for words in on_the_host for word in words)


@pytest.mark.parametrize('way_out', EVERY_WAY_OUT)
@pytest.mark.parametrize('host', LAID_OUT_LIKE_THE_CONTAINER)
def test_on_such_a_host_dockers_own_words_are_the_ones_the_helper_built(host, way_out):
    """Every way out, on every host of the table: the line that is started is
    exactly what _py_prefix() built - `docker exec -i -w /home/trader/mmr`, the
    variables, the container's name - and then the command an ordinary host
    starts.

    On f9255e8: the same on every host but the two with a home directory of
    /home, where docker was told `-w /home/trader/trader/mmr` (the liquidation
    helper excepted, which starts docker itself and was never translated). With
    the repository for a root and the whole line translated (f43ce33) the four
    with a checkout at /home/trader or at /home failed as well:
    `-w /home/trader/mmr/mmr` and `-w /home/trader/mmr/trader/mmr`."""
    module, fake = _on_a_host(*LAID_OUT_LIKE_THE_CONTAINER[host])
    asyncio.run(EVERY_WAY_OUT[way_out](module.MMRHelpers))
    built = module._py_prefix()
    assert built[:5] == ['docker', 'exec', '-i', '-w', CONTAINER_ROOT] and built[-1] == 'mmr-mmr-1'
    assert [run.argv for run in fake.runs] == [built + list(words) for words in _the_words_after_dockers(way_out)]
    assert all(_as_docker_reads_it(run.argv).directory == CONTAINER_ROOT for run in fake.runs)


@pytest.mark.parametrize('exit_', EXITS)
@pytest.mark.parametrize('host', LAID_OUT_LIKE_THE_CONTAINER)
def test_an_exit_asked_on_such_a_host_reaches_the_order_entry_through_the_container(host, exit_):
    """The exits of the table above, asked on a host laid out like the container,
    with docker starting nothing in a directory the container does not have: the
    one order arrives at trader_service's order entry through the container, as
    it does from the same host in host mode, and the command is the same words.

    On f9255e8: the same on every host but the two with a home directory of
    /home, where docker refused and nothing arrived through the container. With
    the repository for a root and the whole line translated (f43ce33) nothing
    arrived from a checkout at /home/trader or at /home either - an exit that
    went out before the repair and not after it."""
    ask, order = EXITS[exit_]
    load = functools.partial(_on_a_host, *LAID_OUT_LIKE_THE_CONTAINER[host])
    on_the_host, host_words = _session('host', ask, load)
    in_the_container, container_words = _session('container', ask, load, child=_TheContainerHasOneCheckout)
    assert on_the_host.orders == [order]
    assert in_the_container.orders == [order]
    assert container_words == host_words and len(host_words) == 1


@pytest.mark.parametrize('cancel', CANCELS)
@pytest.mark.parametrize('host', LAID_OUT_LIKE_THE_CONTAINER)
def test_a_cancel_asked_on_such_a_host_reaches_trader_service_through_the_container(host, cancel):
    """The same for the two cancels. (On f9255e8 and on f43ce33: as for the exits -
    with a home directory of /home nothing was cancelled through the container
    before the repair, and from a checkout at /home/trader or at /home nothing
    after it.)"""
    ask, call = CANCELS[cancel]
    load = functools.partial(_on_a_host, *LAID_OUT_LIKE_THE_CONTAINER[host])
    on_the_host, host_words = _session('host', ask, load)
    in_the_container, container_words = _session('container', ask, load, child=_TheContainerHasOneCheckout)
    assert on_the_host.more_than_reads == [call]
    assert in_the_container.more_than_reads == [call]
    assert container_words == host_words and len(host_words) == 1


@pytest.mark.parametrize('host', [host for host in LAID_OUT_LIKE_THE_CONTAINER
                                  if host != 'a checkout at the top of the filesystem'])
def test_on_such_a_host_a_strategy_path_still_names_the_containers_file(host):
    """What the repair of BUG-102 was for, on the same hosts: docker's words are left
    alone and the path that follows them is translated - <checkout>/strategies/orb.py
    is /home/trader/mmr/strategies/orb.py in the container. (On f9255e8 the path
    reached the container as the $HOME rule, or nothing, left it - the defect - on
    every one of these hosts but the one laid out as the container is, whose
    paths are the container's.

    Not stated for a checkout at the top of the filesystem. A path "goes on from
    the root after a path separator", and no path goes on from `/` that way, so
    nothing but `/` itself is in such a checkout - before the repair and after it.)"""
    checkout, home = LAID_OUT_LIKE_THE_CONTAINER[host]
    module, fake = _on_a_host(checkout, home)
    asyncio.run(module.MMRHelpers.strategies_inspect(strategy=checkout + '/strategies/orb.py'))
    built = module._py_prefix()
    assert fake.last.argv[:len(built)] == built
    assert fake.last.argv[len(built):] == ['python', '-m', 'trader.mmr_cli', '--json', 'strategies', 'inspect',
                                           '--strategy', CONTAINER_ROOT + '/strategies/orb.py']


# A drawn name is next to never `home` or `trader`, so the hosts on which a word
# of docker's is, read as an argument, a path of the HOST are drawn from a list
# of their own: any two of these for the checkout and the home directory.
_AT_THE_CONTAINERS_DIRECTORIES = [
    '/', '/ho', '/home', '/home/trad', '/home/trader', '/home/trader/m', '/home/trader/mmr',
    '/home/trader/mmr/skills', '/home/trader/mmr/dev/mmr', '/home/trader/dev/mmr', '/root', '/opt/mmr']
_any_host = st.one_of(_hosts(), st.tuples(st.sampled_from(_AT_THE_CONTAINERS_DIRECTORIES),
                                          st.sampled_from(_AT_THE_CONTAINERS_DIRECTORIES)))


@functools.lru_cache(maxsize=None)
def _the_helper_whose_docker_line_is_looked_at():
    return load_helpers('container')


def _on_any_host(host, container: str = 'mmr-mmr-1'):
    """The helper in container mode on a host that is a PARAMETER - the root and
    the home directory as `_translate` sets them - talking to a container of that
    name, with its recorder emptied. Returns ``(module, FakeSubprocess)``."""
    root, home = host
    module, fake = _the_helper_whose_docker_line_is_looked_at()
    module._MMR_ROOT, module._CONTAINER = root, container
    module.Path = SimpleNamespace(home=lambda: home)             # _translate_paths asks only for str(Path.home())
    del fake.runs[:]
    return module, fake


@pytest.mark.parametrize('way_out', EVERY_WAY_OUT)
@_SETTINGS
@given(host=_any_host)
def test_on_any_host_dockers_own_words_are_the_ones_the_helper_built(way_out, host):
    """The same for a host that is a PARAMETER - any checkout and any home
    directory, the hosts laid out like the container among them and no assumption
    that they are not: up to and including the container's name the line is
    exactly what _py_prefix() built, `-w /home/trader/mmr` included, and what
    follows is the command an ordinary host starts.

    On f9255e8 this fails wherever the root or the home directory is the
    beginning of the text /home/trader/mmr and is not one of the container's own
    two: a root of `/`, `/ho`, `/home`, `/home/trad`, `/home/trader` or
    `/home/trader/m` (matched without a path boundary), and a home directory of
    `/home` under any other root but the container's checkout (which is replaced
    by itself first) - 77 of the 144 pairs of the list above. On f43ce33: a root
    of `/home` or `/home/trader`, and the same home directory - 33 pairs. (The
    liquidation helper holds on both: it starts docker itself.)"""
    module, fake = _on_any_host(host)
    asyncio.run(EVERY_WAY_OUT[way_out](module.MMRHelpers))
    built = module._py_prefix()
    assert built[:5] == ['docker', 'exec', '-i', '-w', CONTAINER_ROOT] and built[-1] == 'mmr-mmr-1'
    assert [run.argv for run in fake.runs] == [built + list(words) for words in _the_words_after_dockers(way_out)]


def test_for_every_pair_of_those_directories_docker_is_told_the_containers_checkout():
    """The list above, exhaustively: each of its directories for a root with each
    for a home directory, 144 hosts. `close` is docker's words as they were built
    and then the command, and docker is told to work in the container's checkout,
    on every one. Beside it, counted, what translating the whole line makes of
    docker's words with the rule as it is: on 33 of the 144 another directory -
    the hosts on which f43ce33 started nothing. (On f9255e8, measured there with
    its own rule: 77 of the 144.)"""
    moved = []
    for host in itertools.product(_AT_THE_CONTAINERS_DIRECTORIES, repeat=2):
        module, fake = _on_any_host(host)
        asyncio.run(module.MMRHelpers.cli('close F --yes'))
        built = module._py_prefix()
        assert fake.last.argv == built + ['python', '-m', 'trader.mmr_cli', 'close', 'F', '--yes'], host
        assert _as_docker_reads_it(fake.last.argv).directory == CONTAINER_ROOT, host
        if _as_docker_reads_it(module._translate_paths(built)).directory != CONTAINER_ROOT:
            moved.append(host)
    assert len(moved) == 33
    assert {root for root, home in moved if home != '/home'} == {'/home', '/home/trader'}


# What a container may be called, as far as docker is concerned - and among the
# names the words that stand elsewhere in the line.
_container_names = st.one_of(
    st.sampled_from(['mmr-mmr-1', 'docker', 'exec', 'python', 'trader', 'mmr', 'MMR_ROLE', 'MMR_PYTEST']),
    st.from_regex(r'[a-zA-Z0-9][a-zA-Z0-9_.-]{1,12}', fullmatch=True))
# Variables of the session that docker is told to forward by name.
_forwarded = st.lists(st.sampled_from(['MMR_ROLE', 'MMR_APPROVER_KEY', 'MMR_DILL_STRICT', 'MMR_X']), unique=True,
                      max_size=3)


@_SETTINGS
@given(host=_any_host, container=_container_names, forwarded=_forwarded, data=st.data())
def test_what_follows_the_containers_name_is_translated_and_nothing_up_to_it(host, container, forwarded, data):
    """The rule itself, for _invoke: whatever the host, whatever the container is
    called, whatever is forwarded and whatever the command is - paths in the
    checkout and below home, text, docker's own words again - the line that is
    started is what _py_prefix() built, as it built it, and then the command as
    _translate_paths makes it, from its first word on.

    On f9255e8 and on f43ce33 the line was _translate_paths of ALL of it, which
    is something else on the hosts named above."""
    root, home = host
    module, fake = _on_any_host(host, container)
    command = data.draw(st.lists(st.one_of(
        _free_text, _absolute, _words, _tail.map(lambda tail: root + '/' + tail),
        _tail.map(lambda tail: home + '/' + tail), _tail.map(lambda tail: root + tail),
        st.sampled_from([root, home, container, 'docker', 'exec', '-w', '-e'])), max_size=6))
    with environment(**dict.fromkeys(forwarded, 'set')):
        built = module._py_prefix()
        module._invoke(built + command, timeout=5)
    told = _as_docker_reads_it(built)
    assert told.directory == CONTAINER_ROOT and told.container == container and set(forwarded) <= set(told.variables)
    assert fake.last.argv == built + module._translate_paths(command)


@pytest.mark.parametrize('name', ['docker', 'exec', 'python', 'MMR_PYTEST'])
def test_a_container_may_be_called_like_another_word_of_the_line(name):
    """MMR_CONTAINER names the container, and docker lets one be called `docker` or
    `exec`, the word that follows the name, or what a forwarded variable is
    called (MMR_PYTEST is set in every test run and forwarded). On a host the
    repair lost, the name is still the LAST of docker's words and not the first
    word that reads like it: `-w` stays the container's checkout, and a path that
    follows the name is translated.

    On f9255e8: docker's words were these (the root was <checkout>/skills
    there) and the strategy path was not translated - BUG-102. On f43ce33:
    `-w /home/trader/mmr/mmr` for every name."""
    with environment(MMR_CONTAINER=name):
        module, fake = _on_a_host('/home/trader', '/home/trader')
    asyncio.run(module.MMRHelpers.cli('close F --yes'))
    asyncio.run(module.MMRHelpers.strategies_inspect(strategy='/home/trader/strategies/orb.py'))
    built = module._py_prefix()
    assert built[:5] == ['docker', 'exec', '-i', '-w', CONTAINER_ROOT] and built[-1] == name
    close, inspected = fake.runs
    assert close.argv == built + ['python', '-m', 'trader.mmr_cli', 'close', 'F', '--yes']
    assert inspected.argv == built + ['python', '-m', 'trader.mmr_cli', '--json', 'strategies', 'inspect',
                                      '--strategy', CONTAINER_ROOT + '/strategies/orb.py']


@pytest.mark.parametrize('name', ['/Users/you/dev/mmr/compose', '/Users/you/containers/mmr'])
def test_the_containers_name_is_dockers_word_whatever_it_says(name):
    """"Up to and INCLUDING the container's name": the name is not looked at. One
    that reads like a path of the host - in the checkout, below home; docker
    would refuse it, the helper does not judge it - is handed to docker as it was
    set, and the path that follows it is translated.

    On f9255e8 and on f43ce33 such a name was rewritten like any argument."""
    with environment(MMR_CONTAINER=name):
        module, fake = _on_a_host(*MAC)
    asyncio.run(module.MMRHelpers.strategies_inspect(strategy='/Users/you/dev/mmr/strategies/orb.py'))
    built = module._py_prefix()
    assert built[-1] == name
    assert fake.last.argv == built + ['python', '-m', 'trader.mmr_cli', '--json', 'strategies', 'inspect',
                                      '--strategy', CONTAINER_ROOT + '/strategies/orb.py']


@pytest.mark.parametrize('host', [MAC, ('/home/trader', '/root')],
                         ids=['on an ordinary host', 'on a checkout at /home/trader'])
def test_translation_begins_with_the_first_word_after_the_containers_name(host):
    """Docker's words end WITH the container's name, where it stands for the first
    time, whatever the command is: the word that follows the name is the
    command's first and is translated like every other - also when the command
    says the container's name again, and when it is not `python ...`. (No helper
    puts a path there, so it is asked of _invoke.)

    On f9255e8: the same lines, on both hosts. On f43ce33: the same on the
    ordinary host; on the other, docker's `-w` was rewritten with the rest."""
    checkout, home = host
    module, fake = _on_a_host(checkout, home)
    built = module._py_prefix()
    module._invoke(built + [home + '/notes/bhp.md', '/tmp/symbols.csv', 'mmr-mmr-1',
                            home + '/mmr-sweeps/nightly.yaml'], timeout=5)
    assert fake.last.argv == built + [CONTAINER_HOME + '/notes/bhp.md', '/tmp/symbols.csv', 'mmr-mmr-1',
                                      CONTAINER_HOME + '/mmr-sweeps/nightly.yaml']


# Every place in the helper file that starts docker with a command for the
# container: the three that go through _invoke by way of the CLI or a program
# and the two that call subprocess.run themselves (ENTRY_POINTS), and the farm
# probe, which calls _invoke itself.
PLACES_THAT_START_DOCKER = {
    **ENTRY_POINTS,
    'the farm probe': lambda module: asyncio.run(module.MMRHelpers.ib_data_farms()),
}


@pytest.mark.parametrize('place', PLACES_THAT_START_DOCKER)
@pytest.mark.parametrize('host', LAID_OUT_LIKE_THE_CONTAINER)
def test_every_place_that_starts_docker_hands_it_the_words_the_helper_built(host, place):
    """Not only the ways out: whatever starts docker, on every host of the table,
    hands it the words _py_prefix() built and tells it to work in the container's
    checkout.

    On f9255e8: the same but for the four places that go through _invoke on the
    two hosts with a home directory of /home; on f43ce33 those four places failed
    on the hosts with a checkout at /home/trader or at /home as well. The two
    places that call subprocess.run themselves hold on both: they never
    translated anything."""
    module, fake = _on_a_host(*LAID_OUT_LIKE_THE_CONTAINER[host])
    PLACES_THAT_START_DOCKER[place](module)
    built = module._py_prefix()
    assert len(fake.runs) == 1
    assert fake.last.argv[:len(built)] == built
    assert _as_docker_reads_it(fake.last.argv).directory == CONTAINER_ROOT


def _functions_that(wanted) -> set:
    """The names of the functions of the helper file in whose body ``wanted`` is
    true of some node (a lambda belongs to the function it is written in)."""
    found = set()

    def visit(node, inside):
        for child in ast.iter_child_nodes(node):
            name = child.name if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)) else inside
            if wanted(child):
                found.add(name)
            visit(child, name)

    visit(ast.parse(HELPERS_PATH.read_text()), '(the module)')
    return found


def _calls(function: str):
    """Is a node a call of ``function`` (`f(...)`, or `subprocess.run(...)` for
    'subprocess.run')?"""
    return lambda node: isinstance(node, ast.Call) and ast.unparse(node.func) == function


def test_docker_is_named_and_a_line_is_translated_where_these_tests_look():
    """What the tests above go by, held to the helper file itself, so that another
    way of building a docker line - or another container runtime - cannot stay
    out of them: the word `docker` is written in four functions (the probe for
    a running container, _py_prefix, the function that knows docker's words, and
    since 2026-12-22 the one that ends a timed-out backtest in the container,
    whose line holds no path of the host), nothing names podman, and a line is
    translated in ONE place -
    _invoke, which asks first how many of its words are docker's. Whatever else
    starts a process hands it the line as it was built.

    (On f9255e8 and on f43ce33: `docker` in the first two, and _invoke translated
    the line it was handed, whole.)"""
    def is_the_word(word):
        return lambda node: isinstance(node, ast.Constant) and node.value == word

    assert _functions_that(is_the_word('docker')) == {
        '_container_running', '_py_prefix', '_dockers_own_words', '_end_in_the_container'}
    assert _functions_that(is_the_word('podman')) == set()
    assert _functions_that(_calls('_translate_paths')) == {'_invoke'}
    assert _functions_that(_calls('_dockers_own_words')) == {'_invoke'}


def test_a_command_that_is_not_dockers_is_translated_as_it_always_was():
    """Where commands run is asked twice for one command: when its first words are
    chosen (_py_prefix) and when it is started (_invoke). When the answer changes
    in between - the stack comes up while a session that fell back to the host
    is asking - a command built for the HOST is started as if it were the
    container's, and all of it is translated. That is older than the unit and is
    not repaired here; this holds only that the repair of docker's words does not
    reach it. A line that does not begin `docker exec` has no words of docker's,
    also when the container's name stands in it as an argument: what is started
    is _translate_paths of the whole line, on f9255e8, on f43ce33 and now (the
    directory after `--project` included, which each of the three made the
    container's checkout)."""
    module, fake = _on_a_host(*MAC, mode='host')
    command = module._py_prefix() + ['python', '-m', 'trader.mmr_cli', 'cancel', 'mmr-mmr-1',
                                     '/Users/you/notes/bhp.md']
    assert command[:3] == ['uv', 'run', '--project'] and command[3].startswith('/Users/you/dev/mmr')
    module._exec_mode_cache = 'container'                         # the answer changes before the command is started
    module._invoke(list(command), timeout=5)
    assert fake.last.argv == module._translate_paths(command) == [
        'uv', 'run', '--project', CONTAINER_ROOT, 'python', '-m', 'trader.mmr_cli', 'cancel', 'mmr-mmr-1',
        CONTAINER_HOME + '/notes/bhp.md']


def test_a_docker_line_that_does_not_name_the_container_is_started_as_it_always_was():
    """No helper builds one - _py_prefix() ends every docker line with the
    container's name - so this is only that looking for the name cannot raise on
    the way of a command: the line is translated whole and started, on f9255e8,
    on f43ce33 and now."""
    module, fake = _on_a_host(*MAC)
    line = ['docker', 'exec', '-i', 'another-container', 'python', '-m', 'trader.mmr_cli', 'close', 'F', '--yes',
            '/Users/you/notes/bhp.md']
    module._invoke(list(line), timeout=5)
    assert fake.last.argv == line[:-1] + [CONTAINER_HOME + '/notes/bhp.md']


@_SETTINGS
@given(host=_any_host, command=st.lists(st.one_of(_free_text, _absolute, _words), max_size=6))
def test_on_the_host_a_command_is_started_as_it_was_built_whatever_the_host(host, command):
    """Host mode has no words of docker's and no translation: on any host, the
    hosts laid out like the container among them, what _invoke starts is the
    line it was handed, word for word - `uv run --project <root>` and the
    command. (The same on f9255e8 and on f43ce33: nothing of the repair of
    docker's words is on this side.)"""
    root, home = host
    module, fake = _on_any_host(host)
    line = ['uv', 'run', '--project', root, 'python', '-m', 'trader.mmr_cli', *command, root + '/strategies/orb.py',
            home + '/notes/bhp.md', CONTAINER_ROOT]
    module._exec_mode_cache = 'host'
    try:
        module._invoke(list(line), timeout=5)
    finally:
        module._exec_mode_cache = 'container'
    assert fake.last.argv == line


# --------------------------------------------------------------------------- where a command is started

# BUG-102 has a host half: the directory a helper's command is STARTED in is
# <repo>/skills as well. `strategies create` writes
# <repo>/skills/strategies/<name>.py, and a relative argument is read against
# skills/. The repair moved that directory to the repository together with the
# constant - and the second review of the unit asked for an exit, through the
# real stack, in a session whose environment holds a RELATIVE path. The child
# reads such a path against the directory it is started in, and before `mmr`
# does anything a command asks for it reads its configuration (`MMR()` ->
# `Container()`):
#
#   TRADER_CONFIG=../config_defaults/trader.yaml    written against <repo>/skills,
#                                                   as a session that runs there has it
#       started in <repo>/skills   found: `cancel-all` cancels, `close` cancels
#                                  the stop and sends the order
#       started in <repo>          "configuration_file is not found
#                                  ../config_defaults/trader.yaml or TRADER_CONFIG
#                                  set incorrectly": nothing cancelled, nothing sent
#   TRADER_CONFIG=config_defaults/trader.yaml       written against the repository
#       the other way round
#
# An exit that goes out today may not be lost to a repair, and which of the two
# readings is the right one is a choice (every file of the project sets
# TRADER_CONFIG absolute: start_services.sh, Dockerfile, docker-compose.yml). So the
# move was taken out again and is the owner's to decide; until then a command is
# started where it always was. The tests below hold that: the ways out of the
# table above in such a session, with the configuration read by the real loader
# in the directory the command is really started in. And they state the other
# side as strict expected failures, so that on the day the directory moves both
# sides are in front of whoever moves it.

WRITTEN_AGAINST_SKILLS = '../config_defaults/trader.yaml'
WRITTEN_AGAINST_THE_REPOSITORY = 'config_defaults/trader.yaml'
THE_CONFIGURATION = REPO / 'config_defaults' / 'trader.yaml'


@contextlib.contextmanager
def _started_like(directory, trader_config: str):
    """This process, for a moment, as the child begins: in the directory it is
    started in, with TRADER_CONFIG as its environment has it."""
    here = os.getcwd()
    with mock.patch.dict(os.environ, {'TRADER_CONFIG': trader_config}):
        os.chdir(directory)
        try:
            yield
        finally:
            os.chdir(here)


def _the_configuration_read(directory, trader_config: str) -> Path:
    """The file `mmr` reads its configuration from when it is started in
    ``directory`` with that TRADER_CONFIG: the real loader, there. Raises what the
    loader raises - ValueError, "configuration_file is not found ... or
    TRADER_CONFIG set incorrectly" - which in the child ends the command before
    anything is sent."""
    with _started_like(directory, trader_config):
        return Path(Container('not read: TRADER_CONFIG is set').config_file).resolve()


def _the_configuration_the_child_reads(run) -> Path:
    """The same, for a command a helper started: its working directory, and the
    environment the helper handed it."""
    return _the_configuration_read(run.kwargs['cwd'], run.env['TRADER_CONFIG'])


class _ReadsItsConfigurationFirst:
    """What answers for a command a helper starts, begun as the real child begins:
    the configuration is read first, in the directory the command is started in.
    Found: the command is run by the real CLI and the real SDK. Not found: it
    ends there with the loader's words, as the real one does, and nothing is
    run."""

    def __init__(self, sdk):
        self._found = InProcessMmr(sdk)

    def __call__(self, run):
        try:
            _the_configuration_the_child_reads(run)
        except ValueError as ex:
            return subprocess.CompletedProcess(run.argv, 1, stdout='', stderr=f'ValueError: {ex}\n')
        return self._found(run)


@pytest.fixture
def a_checkout_with_a_configuration(checkout):
    """A checkout that has what the repository has for this: a skills/ directory
    and a configuration file in a directory beside it."""
    (checkout / 'skills').mkdir()
    (checkout / 'config_defaults').mkdir()
    (checkout / 'config_defaults' / 'trader.yaml').write_text(THE_CONFIGURATION.read_text())
    return checkout


@pytest.mark.parametrize('started_in,written,found', [
    ('skills', WRITTEN_AGAINST_SKILLS, True),              # the review's R08 and R20, before the repair and now
    ('.', WRITTEN_AGAINST_SKILLS, False),                  # the same, were the command started in the repository
    ('skills', WRITTEN_AGAINST_THE_REPOSITORY, False),     # the review's R07, before the repair and now
    ('.', WRITTEN_AGAINST_THE_REPOSITORY, True),           # the same, were the command started in the repository
])
def test_the_loader_reads_a_relative_trader_config_against_the_directory_it_is_started_in(
        a_checkout_with_a_configuration, started_in, written, found):
    """The mechanism, with the real loader on a checkout of its own: a relative
    TRADER_CONFIG is a path from the working directory, so each of the two ways
    to write it is found from one of the two directories and not from the other
    - with the words the review's child ended in."""
    checkout = a_checkout_with_a_configuration
    if found:
        assert _the_configuration_read(checkout / started_in, written) == checkout / 'config_defaults' / 'trader.yaml'
    else:
        with pytest.raises(ValueError, match='configuration_file is not found .* or TRADER_CONFIG set incorrectly'):
            _the_configuration_read(checkout / started_in, written)


@pytest.mark.parametrize('way_out', WAYS_OUT)
def test_a_way_out_in_a_session_whose_trader_config_is_written_against_skills_finds_its_configuration(
        monkeypatch, way_out):
    """The repository's own helper file, on the host, in a session that has
    TRADER_CONFIG=../config_defaults/trader.yaml: every command a way out starts
    - the eight exits, the two cancels and the liquidation helper, which hands
    over the live environment itself - is started in <repo>/skills with the
    variable as it was written, and the real loader, there, finds the file. (The
    review's R08 and R20: lost when the command was started in the repository.)"""
    monkeypatch.setenv('TRADER_CONFIG', WRITTEN_AGAINST_SKILLS)
    module, fake = load_helpers('host')
    asyncio.run(WAYS_OUT[way_out](module.MMRHelpers))
    assert fake.runs
    for run in fake.runs:
        assert run.kwargs['cwd'] == str(STARTED_IN)
        assert run.env['TRADER_CONFIG'] == WRITTEN_AGAINST_SKILLS
        assert _the_configuration_the_child_reads(run) == THE_CONFIGURATION


@pytest.mark.parametrize('exit_', EXITS)
def test_an_exit_in_such_a_session_reaches_the_order_entry(monkeypatch, exit_):
    """The same session, the command begun as the real child begins: the
    configuration is found and the one order arrives."""
    monkeypatch.setenv('TRADER_CONFIG', WRITTEN_AGAINST_SKILLS)
    ask, order = EXITS[exit_]
    on_the_host, words = _session('host', ask, child=_ReadsItsConfigurationFirst)
    assert on_the_host.orders == [order] and len(words) == 1


def test_cancel_all_and_then_close_in_such_a_session_both_arrive(monkeypatch):
    """The review's R20 as it was asked: every order cancelled, then the position
    closed. Started in the repository, neither happened."""
    monkeypatch.setenv('TRADER_CONFIG', WRITTEN_AGAINST_SKILLS)

    async def ask(helpers):
        await helpers.cancel_all()
        await helpers.cli('close F --yes')

    on_the_host, words = _session('host', ask, child=_ReadsItsConfigurationFirst)
    assert on_the_host.more_than_reads == ['cancel_all', 'place_order_simple']
    assert on_the_host.orders == [SentOrder(9599491, 'F', 'SELL', 100.0, True, None)]
    assert words == [['cancel-all'], ['close', 'F', '--yes']]


# The other side, which is the owner's to decide. It was repaired on 2026-12-13
# (eabe934) and taken out again on 2026-12-14, after the second review: see the
# head of this section. The question has no number in the decision list yet.
THE_HOST_HALF = (
    'decision needed: new, not yet numbered (second review of fix unit U17, 2026-12-14) - BUG-102, the host '
    'half: a helper\'s command is started in <repo>/skills, not in the repository, so `strategies create` writes '
    '<repo>/skills/strategies/<name>.py and a relative argument is read against skills/. Starting it in the '
    'repository also moves what a relative path in the session\'s environment is read against: with '
    'TRADER_CONFIG written against <repo>/skills, `cancel-all` and `close` work today and would end in '
    '"configuration_file is not found" (nothing cancelled, nothing sent); written against the repository it is '
    'the other way round. Move the directory and accept that, or leave it where it is')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=THE_HOST_HALF)
@pytest.mark.parametrize('entry', ENTRY_POINTS)
def test_on_the_host_a_command_is_started_in_the_repository(entry):
    module, fake = load_helpers('host')
    ENTRY_POINTS[entry](module)
    assert fake.last.kwargs['cwd'] == str(REPO)


class _RunWhereItIsStarted:
    """What answers for a command a helper starts: the real CLI, in this process,
    in the directory the command is started in. (For a command that only writes
    a file; the SDK it is handed is asked for nothing.)"""

    def __call__(self, run):
        here = os.getcwd()
        os.chdir(run.kwargs['cwd'])
        try:
            result = run_mmr(run.cli_argv, RecordingSdk())
        finally:
            os.chdir(here)
        return subprocess.CompletedProcess(run.argv, result.returncode, stdout=result.stdout, stderr=result.stderr)


def _strategy_files(checkout) -> list:
    """Every file `strategy_create('momentum_breakout')` left below ``checkout``,
    as paths from its root - asked of the helper file where the checkout keeps
    it, the command run by the real CLI where it is started."""
    module, fake = _a_copy_at(checkout / 'skills' / 'mmr-skill' / 'scripts' / 'mmr_helpers.py', 'host')
    fake.respond = _RunWhereItIsStarted()
    asyncio.run(module.MMRHelpers.strategy_create('momentum_breakout'))
    return sorted(str(found.relative_to(checkout)) for found in checkout.rglob('momentum_breakout.py'))


def test_strategy_create_on_the_host_writes_one_template(a_checkout_with_a_configuration):
    """What does not wait for the decision: the helper's command is the CLI's
    `strategies create`, it runs, and it leaves exactly one file of that name."""
    assert len(_strategy_files(a_checkout_with_a_configuration)) == 1


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=THE_HOST_HALF)
def test_strategy_create_on_the_host_writes_into_the_strategies_directory_of_the_repository(
        a_checkout_with_a_configuration):
    """skills/mmr-skill/SKILL.md: "Create template strategy file in `strategies/`" -
    the directory the strategy loader reads. Today the file is
    skills/strategies/momentum_breakout.py."""
    assert _strategy_files(a_checkout_with_a_configuration) == ['strategies/momentum_breakout.py']


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=THE_HOST_HALF)
@pytest.mark.parametrize('way_out', ['the whole long is closed', 'every order is cancelled'])
def test_a_way_out_in_a_session_whose_trader_config_is_written_against_the_repository_arrives(monkeypatch, way_out):
    """The review's R07: TRADER_CONFIG=config_defaults/trader.yaml, as a session
    that runs in the repository has it. Today the command ends in
    "configuration_file is not found" and trader_service is asked for nothing."""
    monkeypatch.setenv('TRADER_CONFIG', WRITTEN_AGAINST_THE_REPOSITORY)
    on_the_host, _ = _session('host', WAYS_OUT[way_out], child=_ReadsItsConfigurationFirst)
    assert len(on_the_host.more_than_reads) == 1

