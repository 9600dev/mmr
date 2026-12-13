"""The skill helper knows where the repository is (BUG-102).

``skills/mmr-skill/scripts/mmr_helpers.py`` has one constant for the repository
and uses it three ways: it is the project ``uv run`` is pointed at, the working
directory of every command a helper starts, and - in container mode - the prefix
``_translate_paths`` rewrites to the container's checkout (/home/trader/mmr).

From the day the skills moved under ``skills/`` the constant named
``<repo>/skills``. ``uv`` still found the project by walking up, so the helpers
kept working and nothing looked: a strategy file handed over as an absolute host
path - the documented way - went to a path the container does not have, and
``strategy_create`` on the host wrote ``<repo>/skills/strategies/x.py``.

The invariant of record is tests/invariants/test_sdk_script_is_one_program.py (a
repository path names the same file in the container's checkout; a match is on a
path boundary; only an argument that IS a path is translated). This file holds
what the repair has to hold beside it:

* the constant is held against the CHECKOUT - ``<root>/pyproject.toml`` and
  ``<root>/trader/mmr_cli.py`` exist - and so is everything derived from it on
  the host: the project ``uv`` is given and the directory a command is started in;
* the translation rule for hosts that are PARAMETERS: any checkout and any home
  directory, the one below, beside or above the other, where the spec states it
  for three fixed roots;
* none of it touches a command that places or cancels an order. Those carry no
  path: in container mode they are word for word what they are on the host, and
  an exit an agent asks for reaches trader_service's order entry as the same one
  order either way.
"""
from __future__ import annotations

import asyncio
import functools
import importlib.util
import inspect
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import assume, given, settings
from hypothesis import strategies as st
from ib_async import Contract

from agent_surface_harness import (HELPERS_PATH, PLAUSIBLE_ARGUMENTS, REPO, STATE_CHANGING_HELPERS,  # noqa: F401
                                   AccountRpc, Holding, InProcessMmr, SentOrder, load_helpers,
                                   no_role_from_the_shell, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)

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


# Every way a helper starts a command. The first three go through _invoke; the
# last two call subprocess.run themselves (to pipe an answer to a prompt).
ENTRY_POINTS = {
    'a text helper': lambda module: module._run_cli_sync('orders'),
    'a JSON helper': lambda module: module._run_cli_json_sync('proposals'),
    'an SDK script': lambda module: module._run_sdk_script_sync('print(1)'),
    'close_all_positions': lambda module: asyncio.run(module.MMRHelpers.close_all_positions()),
    'universe_delete': lambda module: asyncio.run(module.MMRHelpers.universe_delete('old_watchlist')),
}


@pytest.mark.parametrize('entry', ENTRY_POINTS)
def test_on_the_host_a_command_runs_in_the_repository_under_uv_pointed_at_the_repository(entry):
    """Host mode: `uv run --project <repo>` (the directory that holds pyproject.toml,
    not one uv has to walk up from) and the repository as the working directory -
    which is what a relative argument is resolved against and where
    `strategies create` writes `strategies/<name>.py`."""
    module, fake = load_helpers('host')
    ENTRY_POINTS[entry](module)
    run = fake.last
    assert run.argv[:4] == ['uv', 'run', '--project', str(REPO)]
    assert run.kwargs['cwd'] == str(REPO)


@pytest.mark.parametrize('entry', ENTRY_POINTS)
def test_in_container_mode_the_command_runs_in_the_containers_checkout(entry):
    """Container mode is unchanged by the constant: docker is told the container's
    own checkout, and the docker client itself is started in a directory that
    exists."""
    module, fake = load_helpers('container')
    ENTRY_POINTS[entry](module)
    run = fake.last
    assert run.argv[:5] == ['docker', 'exec', '-i', '-w', CONTAINER_ROOT]
    assert Path(run.kwargs['cwd']).is_dir()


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


def _session(mode: str, ask) -> tuple:
    """One agent session in ``mode`` on an account that holds BOOK: the helper's
    command is run by the real CLI and the real SDK. Returns trader_service as it
    was asked, and the words of each command the helper started."""
    module, fake = load_helpers(mode)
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
    fake.respond = InProcessMmr(sdk)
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
