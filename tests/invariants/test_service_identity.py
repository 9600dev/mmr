"""Invariant spec: which account, port and mode a process acts on.

THE HARM
    An order sent to an account the operator did not choose: real money traded by a service
    whose mode nobody stated, by one that read a misspelt word as the other mode, or by an
    executor that believes it is paper beside a trader pinned to a live account. Paper and
    live differ by one word in a file and one variable in an environment, and the two
    services resolve them separately.

WHAT IS STATED
    1. The spelling rule. A mode is exactly ``paper`` or ``live``, case- and
       whitespace-insensitive; every other text refuses. Exhaustive over a small alphabet and
       sampled over all text.

    2. The lattice. Five inputs decide the identity and each has a handful of values that
       matter:

           trading_mode in the YAML   absent / null / paper / live / 'Paper' / ' live ' / junk
           TRADING_MODE               unset / '' / paper / live / 'Paper'
           PAPER_TRADING              unset / true / false
           IB_ACCOUNT                 unset / '' / a D id / a U id
           IB_SERVER_PORT             unset / the paper port / the live port

       All 1,260 combinations are resolved three ways and each must give the answer WRITTEN
       OUT BELOW (``todays_identity`` / ``todays_consumers`` - a second statement of the rule,
       not an import of the first): by the pure ``resolve_identity``; by the real
       ``Container`` (the dict it resolves constructors from, and its typed config); and by
       the real ``Trader`` and ``StrategyRuntime`` constructors with the real ``AutoExecutor``
       the real ``connect()`` builds.

       Each cell is resolved BY ITSELF, under its own environment: its own ``Container``,
       ``Trader`` and runtime, and its own ``connect()`` - so the executor recorded for a cell
       is the one that was built for it, in every one of the 972 cells that resolve
       (``resolve_each_cell_by_itself``; an executor planted to say what it was built under
       shows it). And past the lattice: for ANY text in IB_ACCOUNT, any accepted spelling of
       PAPER_TRADING, any port and any accounts in the file, the executor believes what the
       mode its runtime was given says, and nothing else decides it.
       (ANY text: account ids of the length IBKR issues - ``DU1234567``, ``U12345678`` - the
       same written badly, and generated text, in IB_ACCOUNT, in the per-mode account
       variables and in the file; and the ports IB itself calls paper and live. Until review
       it was said of eight ids of at most five characters: "what the property below draws
       for an account", further down, and ``TestWhatIsDrawnForAnAccount``.)

       Beside the lattice: an account that is NOT EMPTY but blank, or has whitespace around
       it. It is the account exactly as written - for all such text in the pure function,
       and through the real ``Container`` and ``Trader``, whose pin then refuses to start.

       And an account that is NOT THERE: the mode's own account absent from the file,
       written with no value, or empty, beside the other mode's - with or without an
       ``ib_account`` key in the file. The identity names the mode's own account, or
       IB_ACCOUNT, or NO account (and the trader's pin refuses to start): never the other
       mode's account and never the file's ``ib_account``. For all such files in the pure
       function, and through the real ``Container`` and ``Trader``.

    3. What must hold. BUG-86 - an executor built for paper implies the trader's account is
       a paper account - holds since owner decision 14a (PAPER_TRADING no longer replaces the
       paper flag of the Trader or of the runtime). One property still FAILS today, as
       xfail(strict), naming its defect:
       BUG-87 - an absent or null mode never selects the live account.

READING THE TABLE
    It pins TODAY'S answers so that any change is seen, cell by cell. Most cells are also what
    the system should do. The ones marked BUG-87 below are not: they are pinned as they are
    because the fix is the owner's decision (wave-2 register, decision 15), and the
    properties in section 3 say what is right. When the owner decides, those lines of the
    table change WITH the xfail markers. (The lines that were BUG-86's changed that way on
    2026-12-15, with decision 14a: ``todays_consumers`` no longer reads PAPER_TRADING.)

Nothing here opens a socket or reads a file outside pytest's tmp directory.
"""
import contextlib
import gc
import inspect
import itertools
import os
import random
import re
from typing import NamedTuple, Optional
from unittest.mock import MagicMock

import duckdb
import pytest
import yaml
from hypothesis import given, settings
from hypothesis import example
from hypothesis import Phase, find
from hypothesis import strategies as st

import trader.strategy.strategy_runtime as runtime_module
from trader.config import MMRConfig
from trader.container import Container
from trader.strategy.auto_executor import AutoExecutor
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.service_identity import normalise_mode, resolve_identity
from trader.trading.trading_runtime import AccountNotPinnedError, Trader

# ── fixtures that are not the unit ones ──────────────────────────────────────────────────────
# Two accounts of each kind (the file's and the variable's) and host-style ports in the file
# against the gateway container's in the variable: no cell can be right by coincidence.
PAPER_ACCOUNT, LIVE_ACCOUNT = 'DU111', 'U999'
PAPER_PORT, LIVE_PORT = 7497, 7496

BASE_YAML = f"""\
ib_server_address: 127.0.0.1
ib_paper_account: {PAPER_ACCOUNT}
ib_live_account: {LIVE_ACCOUNT}
ib_paper_port: {PAPER_PORT}
ib_live_port: {LIVE_PORT}
trading_runtime_ib_client_id: 905
strategy_runtime_ib_client_id: 907
universe_library: Universes
zmq_pubsub_server_address: tcp://127.0.0.1
zmq_pubsub_server_port: 1
zmq_rpc_server_address: tcp://127.0.0.1
zmq_rpc_server_port: 1
zmq_strategy_rpc_server_address: tcp://127.0.0.1
zmq_strategy_rpc_server_port: 1
zmq_messagebus_server_address: tcp://127.0.0.1
zmq_messagebus_server_port: 1
strategies_directory: strategies
strategy_config_file: strategy_runtime.yaml
"""

# label -> (the YAML line, the value the key then has: None when nothing is stated)
YAML_MODE = {
    'absent': ('', None),
    'null': ('trading_mode:\n', None),
    'paper': ('trading_mode: paper\n', 'paper'),
    'live': ('trading_mode: live\n', 'live'),
    'Paper': ('trading_mode: Paper\n', 'Paper'),
    ' live ': ('trading_mode: " live "\n', ' live '),
    'junk': ('trading_mode: papr\n', 'papr'),
}
# label -> the variable's value (None: not set)
TRADING_MODE = {'unset': None, 'empty': '', 'paper': 'paper', 'live': 'live', 'Paper': 'Paper'}
PAPER_TRADING = {'unset': None, 'true': 'true', 'false': 'false'}
IB_ACCOUNT = {'unset': None, 'empty': '', 'D-id': 'DU222', 'U-id': 'U888'}
IB_SERVER_PORT = {'unset': None, 'paper-port': '4004', 'live-port': '4003'}
VARIABLES = (('TRADING_MODE', TRADING_MODE), ('PAPER_TRADING', PAPER_TRADING),
             ('IB_ACCOUNT', IB_ACCOUNT), ('IB_SERVER_PORT', IB_SERVER_PORT))


class Cell(NamedTuple):
    labels: tuple
    yaml_mode: Optional[str]            # the YAML key's value, None when absent or null
    env: dict                           # variable -> value, None when not set

    def environment(self) -> dict:
        return {name: value for name, value in self.env.items() if value is not None}


def cells():
    for labels in itertools.product(YAML_MODE, *(values for _, values in VARIABLES)):
        env = {name: values[label] for (name, values), label in zip(VARIABLES, labels[1:])}
        yield Cell(labels, YAML_MODE[labels[0]][1], env)


CELLS = list(cells())


# ═════════════════════════════════════════════════════════════════════════════════════════════
# TODAY'S RULE, written out. This is the table: every cell's expected answer comes from here.
# ═════════════════════════════════════════════════════════════════════════════════════════════

REFUSED = 'REFUSED'

# The answers the owner has to decide (decision 15). Pinned so a change is seen, not because
# they are right - section 3 states what is.
MODE_WHEN_NOTHING_NAMES_ONE = 'live'                                    # BUG-87


def todays_identity(yaml_mode, trading_mode, ib_account, ib_server_port,
                    accounts=(PAPER_ACCOUNT, LIVE_ACCOUNT), ports=(PAPER_PORT, LIVE_PORT)):
    """(mode, account, port, paper flag) for one process, or REFUSED.

    Each argument is what is stated, None when nothing is: the YAML's ``trading_mode`` and
    the three variables. ``accounts`` / ``ports`` are the file's (paper, live) pairs.
    """
    # The mode: the variable when it is SET - an empty one is a value, and no mode - else the file's.
    stated = trading_mode if trading_mode is not None else yaml_mode
    if stated is None:
        mode = MODE_WHEN_NOTHING_NAMES_ONE
    elif stated.strip().lower() in ('paper', 'live'):
        mode = stated.strip().lower()
    else:
        return REFUSED
    paper = mode == 'paper'
    # A NON-EMPTY IB_ACCOUNT / IB_SERVER_PORT replaces what the mode chose, compared with nothing
    # (one half of BUG-86); otherwise the file's value for the mode, never the other mode's.
    account = ib_account if ib_account else accounts[0 if paper else 1]
    port = int(ib_server_port) if ib_server_port else ports[0 if paper else 1]
    return (mode, account, port, paper)


class Consumers(NamedTuple):
    trader: tuple                       # (account, port, paper flag) the Trader is built with
    runtime: tuple                      # (paper flag, trading_mode) the StrategyRuntime is built with
    executor_paper: bool                # AutoExecutor(paper_trading=...)


def todays_consumers(identity, trading_mode, paper_trading) -> Consumers:
    """What each object is built with, given the identity its process resolved.

    The paper FLAG of the Trader and of the runtime (which gates paper_only strategies) is
    the identity's, whatever PAPER_TRADING says: the variable is not read (owner decision
    14a; until then it replaced both flags - the other half of BUG-86). One more input gets
    past the identity: the runtime is handed TRADING_MODE as typed - so 'Paper' is paper to
    the trader and not paper to the executor, which then asks for the live arm (the
    fail-closed direction).
    """
    mode, account, port, paper = identity
    flag = paper
    runtime_mode = trading_mode if trading_mode else mode
    return Consumers(trader=(account, port, flag), runtime=(flag, runtime_mode),
                     executor_paper=(runtime_mode == 'paper'))


def expected_identity(cell: Cell):
    return todays_identity(cell.yaml_mode, cell.env['TRADING_MODE'], cell.env['IB_ACCOUNT'], cell.env['IB_SERVER_PORT'])


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The real stack, resolved once for the whole lattice
# ═════════════════════════════════════════════════════════════════════════════════════════════

class Resolved(NamedTuple):
    refusal: Optional[str]              # the Container refused to load: nothing was built
    written_back: Optional[tuple]       # (mode, account, port, paper) in the dict resolve() reads
    typed: Optional[tuple]              # the same four on the typed config
    trader: Optional[tuple]             # (ib_account, ib_server_port, paper_trading)
    pin_passes: Optional[bool]          # the REAL pin, against a gateway managing exactly that account
    runtime: Optional[tuple]            # (paper_trading, trading_mode)
    executor_paper: Optional[bool]      # the REAL AutoExecutor built by the REAL connect()


def _configuration_environment() -> frozenset:
    """Every variable either layer could read while building these objects (the upper-cased
    name of each mapped YAML key and of each constructor parameter): cleared, so the
    developer's shell cannot decide an answer."""
    names = {key.upper() for key in MMRConfig()._FLAT_KEY_MAP}
    for cls in (Trader, StrategyRuntime):
        names |= {name.upper() for name in inspect.signature(cls.__init__).parameters if name != 'self'}
    return frozenset(names | {'TRADER_CONFIG', 'MMR_APPROVER_KEY', 'MMR_LINK_RECONNECT_PROBES',
                              'MASSIVE_API_KEY', 'TWELVEDATA_API_KEY'})


def _resolve_through_the_real_stack(path: str, executor_flags: dict) -> Resolved:
    """What trader_service.py and strategy_service.py build, built the way they build it:
    ``Container(path)`` then ``resolve(Trader, simulation=False)`` / ``resolve(StrategyRuntime)``
    and ``connect()``. The environment is the caller's."""
    try:
        container = Container(path)
    except ValueError as refusal:
        return Resolved(f'{type(refusal).__name__}: {refusal}', None, None, None, None, None, None)
    config, typed = container.config(), container.typed_config()
    trader = container.resolve(Trader, simulation=False)
    runtime = container.resolve(StrategyRuntime)
    try:
        trader._assert_account_pinned([trader.ib_account])
        pin_passes = True
    except AccountNotPinnedError:
        pin_passes = False
    # connect() opens the stores (about 40 ms), so the executor's flag is kept per distinct
    # runtime: these three constructor arguments are the only ones that vary across the lattice.
    key = (runtime.paper_trading, runtime.trading_mode, runtime.ib_server_port)
    if key not in executor_flags:
        runtime.connect()
        assert isinstance(runtime.auto_executor, AutoExecutor)
        executor_flags[key] = runtime.auto_executor.paper_trading
    return Resolved(
        refusal=None,
        written_back=(config['trading_mode'], config['ib_account'], config['ib_server_port'], config['paper_trading']),
        typed=(typed.trading_mode, typed.ib.account, typed.ib.server_port, typed.paper_trading),
        trader=(trader.ib_account, trader.ib_server_port, trader.paper_trading),
        pin_passes=pin_passes,
        runtime=(runtime.paper_trading, runtime.trading_mode),
        executor_paper=executor_flags[key])


@pytest.fixture(scope='module')
def real(tmp_path_factory) -> dict:
    """labels -> Resolved, for all 1,260 cells."""
    root = tmp_path_factory.mktemp('identity')
    paths = {}
    for index, (label, (line, _)) in enumerate(YAML_MODE.items()):
        path = root / f'trader_{index}.yaml'
        path.write_text(BASE_YAML + f'duckdb_path: {root / "mmr.duckdb"}\n'
                                    f'history_duckdb_path: {root / "history.duckdb"}\n' + line)
        paths[label] = str(path)
    resolved, executor_flags = {}, {}
    with pytest.MonkeyPatch.context() as patch:
        for name in _configuration_environment():
            patch.delenv(name, raising=False)
        # connect() constructs these endpoint classes; none is bound or connected by it.
        for name in ('RPCClient', 'RPCServer', 'MessageBusClient'):
            patch.setattr(runtime_module, name, MagicMock())
        patch.setattr(runtime_module.bus, 'StrategyServiceApi', MagicMock())
        for cell in CELLS:
            for name, value in cell.env.items():
                if value is None:
                    patch.delenv(name, raising=False)
                else:
                    patch.setenv(name, value)
            resolved[cell.labels] = _resolve_through_the_real_stack(paths[cell.labels[0]], executor_flags)
    return resolved


# ═════════════════════════════════════════════════════════════════════════════════════════════
# Every cell resolved BY ITSELF  (added in review - nothing above this line was edited)
# ═════════════════════════════════════════════════════════════════════════════════════════════
# The fixture above hands ONE memo to all 1,260 cells, and the key of that memo - the paper flag,
# mode and port of the runtime - leaves out IB_ACCOUNT. So connect() ran for 18 cells, and each
# of the other 954 that resolve was handed the executor flag of an EARLIER cell, always one with
# IB_ACCOUNT unset. On the code as it stands that flag is also the right one, which is how it
# went unseen: the sentence at the top ("all 1,260 combinations ... the real AutoExecutor the
# real connect() builds"), the executor column of the table, the statement that the executor and
# the trader agree and the cell list of the BUG-86 marker said nothing about the executor of a
# cell for the one input the key left out. Three wrong executors passed this file whole:
#
#     one that believes paper when IB_ACCOUNT is EMPTY - what compose forwards - beside a trader
#     that starts on the live account;
#     one that believes paper when IB_ACCOUNT names a D id, whatever the mode;
#     one that never believes paper when IB_ACCOUNT names a U id - the shape of a FIX of BUG-86,
#     under which the strict marker stayed XFAILED and told nobody to remove it.
#
# pytest uses the LAST fixture of a name in a module, so the one below REPLACES the one above for
# every test of this file. (The lines above are left exactly as they were: an agent adds to this
# file and the owner edits it. The memo's lines still run, on a memo that is always empty.) It
# is the same loop with three differences:
#
#   * Each cell is given a memo of its OWN, an empty one, so connect() runs for it - under its
#     environment, from its file - and the executor recorded for a cell is the one built for it.
#   * What stands in for the endpoint classes keeps nothing it is handed. A MagicMock remembers
#     every call - ``StrategyServiceApi(self)`` among them - and through that runtime its
#     executor and the journal the executor holds open: 972 of them. A runtime and its executor
#     also refer to each other, so the cycle collector is run as the loop goes.
#   * One handle on the trading database stays open while the lattice is resolved. connect()
#     opens that file four times through short-lived connections, and DuckDB builds a whole
#     database instance for each one (9 ms) unless the process already has the file open
#     (0.5 ms): over 3,888 opens, the difference between five seconds and forty. Nothing
#     connect() does is replaced; the file is spelt the way DuckDBConnection spells it
#     (realpath) - another spelling would be another instance, and a lock held against this one.

class _KeepsNothing:
    """Stands in for an endpoint class ``connect()`` constructs, the way it is constructed
    (``RPCClient[TraderServiceApi](...)``), and for the API object handed to the RPC server."""

    def __init__(self, *args, **kwargs):
        pass

    def __class_getitem__(cls, item):
        return cls


def resolve_each_cell_by_itself(root, cells=None, executor=None, collect_every: int = 32) -> dict:
    """labels -> Resolved for ``cells`` (all 1,260 when not given), each under its own
    environment and by its own ``connect()``. ``executor``: a class to build in place of
    AutoExecutor - only the test that plants one passes it."""
    paths = {}
    for index, (label, (line, _)) in enumerate(YAML_MODE.items()):
        path = root / f'trader_{index}.yaml'
        path.write_text(BASE_YAML + f'duckdb_path: {root / "mmr.duckdb"}\n'
                                    f'history_duckdb_path: {root / "history.duckdb"}\n' + line)
        paths[label] = str(path)
    resolved = {}
    with pytest.MonkeyPatch.context() as patch, \
            contextlib.closing(duckdb.connect(os.path.realpath(root / 'mmr.duckdb'))):
        for name in _configuration_environment():
            patch.delenv(name, raising=False)
        for name in ('RPCClient', 'RPCServer', 'MessageBusClient'):
            patch.setattr(runtime_module, name, _KeepsNothing)
        patch.setattr(runtime_module.bus, 'StrategyServiceApi', _KeepsNothing)
        if executor is not None:
            patch.setattr(runtime_module, 'AutoExecutor', executor)
        for number, cell in enumerate(CELLS if cells is None else cells, start=1):
            for name, value in cell.env.items():
                if value is None:
                    patch.delenv(name, raising=False)
                else:
                    patch.setenv(name, value)
            own = {}
            resolved[cell.labels] = _resolve_through_the_real_stack(paths[cell.labels[0]], own)
            # `own` was empty: it holds a flag exactly when connect() ran in THIS call.
            assert len(own) == (0 if resolved[cell.labels].refusal else 1), cell.labels
            if number % collect_every == 0:
                gc.collect()
    return resolved


@pytest.fixture(scope='module')
def real(tmp_path_factory) -> dict:         # noqa: F811 - replaces the fixture of this name above, on purpose
    """labels -> Resolved, for all 1,260 cells, each resolved by itself."""
    return resolve_each_cell_by_itself(tmp_path_factory.mktemp('identity_each_cell'))


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 1. The spelling rule
# ═════════════════════════════════════════════════════════════════════════════════════════════

SPACE = ' \t\n\r\x0b\x0c'


def _independent_reading(text: str) -> Optional[str]:
    """'paper' / 'live' / None, by a route that shares nothing with the implementation: a
    pattern over ASCII, for ASCII text."""
    match = re.fullmatch(rf'[{re.escape(SPACE)}]*(paper|live)[{re.escape(SPACE)}]*', text, re.IGNORECASE | re.ASCII)
    return match.group(1).lower() if match else None


class TestTheSpellingRule:
    def test_every_short_text_over_the_letters_of_the_two_words_is_read_or_refused_correctly(self):
        """EXHAUSTIVE: every string of up to five characters over the seven letters of the
        two words, a capital of each and a space - 111,111 texts. Exactly the ten that spell
        a mode are read as it (paper / Paper / paPer / PaPer; live / Live, alone or with one
        space on either side); every other one refuses."""
        alphabet = 'paerliv' + 'PL' + ' '
        read, refused = [], 0
        for length in range(6):
            for letters in itertools.product(alphabet, repeat=length):
                text = ''.join(letters)
                expected = _independent_reading(text)
                if expected is None:
                    with pytest.raises(ValueError):
                        normalise_mode(text)
                    refused += 1
                else:
                    assert normalise_mode(text) == expected, repr(text)
                    read.append(text)
        assert sorted(read) == sorted(['paper', 'Paper', 'paPer', 'PaPer', 'live', 'Live',
                                       ' live', 'live ', ' Live', 'Live '])
        assert refused == 111_111 - 10

    @given(mode=st.sampled_from(['paper', 'live']), cases=st.lists(st.booleans(), min_size=5, max_size=5),
           before=st.text(alphabet=SPACE, max_size=4), after=st.text(alphabet=SPACE, max_size=4))
    @settings(max_examples=300, deadline=None)
    def test_any_casing_of_a_mode_with_whitespace_around_it_is_that_mode(self, mode, cases, before, after):
        spelt = ''.join(letter.upper() if upper else letter for letter, upper in zip(mode, cases))
        assert normalise_mode(before + spelt + after) == mode

    @given(text=st.text(max_size=12))
    @settings(max_examples=500, deadline=None)
    def test_no_text_is_ever_read_as_anything_but_the_word_it_spells(self, text):
        """Over ALL text: the answer is paper or live, it is the text's own word once
        trimmed and lowered, and everything else refuses. Nothing is defaulted."""
        word = text.strip().lower()
        if word in ('paper', 'live'):
            assert normalise_mode(text) == word
        else:
            with pytest.raises(ValueError):
                normalise_mode(text)

    @pytest.mark.parametrize('near_miss', [
        '', ' ', 'papr', 'pape', 'papers', 'livee', 'liv', 'life', 'paper live', 'live,paper', 'paper-live',
        'p a p e r', 'paper.', '"paper"', "'live'", 'true', 'false', '1', '0', 'yes', 'no', 'none', 'null',
        'sandbox', 'demo', 'test', 'real', 'prod', 'production', 'simulation', 'dry-run', 'LİVE', 'ｌｉｖｅ'])
    def test_a_word_that_is_neither_refuses(self, near_miss):
        with pytest.raises(ValueError):
            normalise_mode(near_miss)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 2. The lattice: every cell, three ways, against the rule written out above
# ═════════════════════════════════════════════════════════════════════════════════════════════

def _differences(pairs) -> str:
    wrong = [f'{labels}: expected {expected!r}, got {got!r}' for labels, expected, got in pairs if expected != got]
    return f'{len(wrong)} cells differ:\n' + '\n'.join(wrong[:15]) if wrong else ''


class TestEveryCellOfTheLattice:
    def test_the_lattice_is_whole_and_every_kind_of_answer_is_in_it(self):
        assert len(CELLS) == 7 * 5 * 3 * 4 * 3 == 1260 and len({cell.labels for cell in CELLS}) == 1260
        answers = [expected_identity(cell) for cell in CELLS]
        assert answers.count(REFUSED) == 288
        resolved = [answer for answer in answers if answer is not REFUSED]
        assert {answer[0] for answer in resolved} == {'paper', 'live'}
        assert {answer[1] for answer in resolved} == {PAPER_ACCOUNT, LIVE_ACCOUNT, 'DU222', 'U888'}
        assert {answer[2] for answer in resolved} == {PAPER_PORT, LIVE_PORT, 4004, 4003}
        # paper under a live-looking account and live under a paper-looking one are both in the
        # table: the identity does not compare the account with the mode (BUG-86).
        assert ('paper', 'U888', PAPER_PORT, True) in resolved and ('live', 'DU222', LIVE_PORT, False) in resolved

    def test_the_pure_function_gives_every_cell_the_answer_written_out_here(self):
        pairs = []
        for cell in CELLS:
            document = yaml.safe_load(BASE_YAML + YAML_MODE[cell.labels[0]][0])
            try:
                got = tuple(resolve_identity(document, cell.environment()))
            except ValueError:
                got = REFUSED
            pairs.append((cell.labels, expected_identity(cell), got))
        assert not _differences(pairs)

    def test_the_real_container_refuses_exactly_the_cells_the_rule_refuses(self, real):
        pairs = [(cell.labels, expected_identity(cell) is REFUSED, real[cell.labels].refusal is not None)
                 for cell in CELLS]
        assert not _differences(pairs)
        refusals = {resolved.refusal for resolved in real.values() if resolved.refusal}
        assert all(refusal.startswith('ValueError: trading_mode must be ') for refusal in refusals)

    def test_the_real_container_resolves_every_other_cell_to_that_identity(self, real):
        """Both views: the dict ``Container.resolve`` hands constructors their values from,
        and the typed config. They never disagree with the rule or with each other."""
        accepted = [cell for cell in CELLS if expected_identity(cell) is not REFUSED]
        assert not _differences((cell.labels, expected_identity(cell), real[cell.labels].written_back)
                                for cell in accepted)
        assert not _differences((cell.labels, expected_identity(cell), real[cell.labels].typed)
                                for cell in accepted)

    def test_the_real_trader_runtime_and_executor_are_built_with_what_the_rule_says(self, real):
        accepted = [cell for cell in CELLS if expected_identity(cell) is not REFUSED]

        def expected(cell) -> Consumers:
            return todays_consumers(expected_identity(cell), cell.env['TRADING_MODE'], cell.env['PAPER_TRADING'])

        assert not _differences((cell.labels, expected(cell).trader, real[cell.labels].trader) for cell in accepted)
        assert not _differences((cell.labels, expected(cell).runtime, real[cell.labels].runtime) for cell in accepted)
        assert not _differences((cell.labels, expected(cell).executor_paper, real[cell.labels].executor_paper)
                                for cell in accepted)

    @given(yaml_mode=st.one_of(st.none(), st.sampled_from(['paper', 'live', 'Paper', ' LIVE\t', 'papr', '']),
                               st.text(max_size=6)),
           trading_mode=st.one_of(st.none(), st.sampled_from(['paper', 'live', ' Live', 'PAPER ', '', 'both']),
                                  st.text(max_size=6)),
           ib_account=st.one_of(st.none(), st.just(''), st.sampled_from(['DU222', 'U888', 'F123', 'du1'])),
           ib_server_port=st.one_of(st.none(), st.integers(min_value=1, max_value=65535).map(str)),
           accounts=st.tuples(st.sampled_from(['DU111', 'DF7', '']), st.sampled_from(['U999', 'I5', ''])),
           ports=st.tuples(st.integers(min_value=1, max_value=65535), st.integers(min_value=1, max_value=65535)))
    @settings(max_examples=600, deadline=None)
    def test_the_rule_holds_for_any_accounts_ports_and_spellings_not_only_the_lattices(
            self, yaml_mode, trading_mode, ib_account, ib_server_port, accounts, ports):
        document = {'ib_paper_account': accounts[0], 'ib_live_account': accounts[1],
                    'ib_paper_port': ports[0], 'ib_live_port': ports[1]}
        if yaml_mode is not None:
            document['trading_mode'] = yaml_mode
        env = {name: value for name, value in (('TRADING_MODE', trading_mode), ('IB_ACCOUNT', ib_account),
                                               ('IB_SERVER_PORT', ib_server_port)) if value is not None}
        expected = todays_identity(yaml_mode, trading_mode, ib_account, ib_server_port, accounts, ports)
        if expected is REFUSED:
            with pytest.raises(ValueError):
                resolve_identity(document, env)
        else:
            assert tuple(resolve_identity(document, env)) == expected


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The executor recorded for a cell is the one built for that cell
# ═════════════════════════════════════════════════════════════════════════════════════════════
# What every statement about an executor in this file rests on, driven by hand. On the code as
# it stands a shared memo and a resolution cell by cell give the same table, so the table cannot
# tell them apart: only an executor that SAYS what it was built under can.

class TestTheExecutorOfACellIsItsOwn:
    # Two of the seven files: one whose mode the file itself names and one whose spelling is
    # normalised, so cells that differ only in WHERE the mode came from are among them.
    SLICE = [cell for cell in CELLS if cell.labels[0] in ('live', 'Paper')]

    def test_an_executor_that_says_what_it_was_built_under_says_the_cells_own_environment(self, tmp_path):
        """A witness is planted in place of the executor: the real AutoExecutor, built by the
        real ``connect()`` with whatever flag that hands it, which then keeps - where its
        paper flag was - that flag AND the four variables of the lattice as they were in the
        environment at the moment it was built.

        For every cell that resolves, the witness recorded for it names that cell's own four
        variables and the flag the rule gives that cell. Under a memo shared between cells -
        whatever its key, short of the whole cell - some cell is answered with the witness of
        another, and this fails. Under the memo the lattice was resolved with until review it
        fails for 258 of these 288 cells: 216 answered by a witness built under another
        IB_ACCOUNT, 108 under another TRADING_MODE, 96 under another PAPER_TRADING."""
        class Witness(AutoExecutor):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.paper_trading = (self.paper_trading, tuple(os.environ.get(name) for name, _ in VARIABLES))

        resolved = resolve_each_cell_by_itself(tmp_path, self.SLICE, executor=Witness)
        accepted = [cell for cell in self.SLICE if expected_identity(cell) is not REFUSED]
        assert len(self.SLICE) == 360 and len(accepted) == 288

        def built_for(cell) -> tuple:
            rule = todays_consumers(expected_identity(cell), cell.env['TRADING_MODE'], cell.env['PAPER_TRADING'])
            return (rule.executor_paper, tuple(cell.env[name] for name, _ in VARIABLES))

        assert not _differences((cell.labels, built_for(cell), resolved[cell.labels].executor_paper)
                                for cell in accepted)
        assert all(resolved[cell.labels].executor_paper is None for cell in self.SLICE if cell not in accepted)

    def test_with_nothing_planted_every_cell_that_resolves_has_a_real_executor_and_no_other_cell_has_one(self, real):
        """The lattice itself: 972 executors for the 972 cells that resolve, each a plain
        flag, and none for a cell whose Container refused."""
        flags = {cell.labels: real[cell.labels].executor_paper for cell in CELLS}
        accepted = [cell for cell in CELLS if expected_identity(cell) is not REFUSED]
        assert len(accepted) == 972
        assert all(type(flags[cell.labels]) is bool for cell in accepted)
        assert all(flags[cell.labels] is None for cell in CELLS if cell not in accepted)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# An account written badly: blank, or with whitespace around it
# ═════════════════════════════════════════════════════════════════════════════════════════════
# The lattice and the property above present an account that is absent, EMPTY or a well-formed
# id. Between "none given" and "an account" lie the ones a hand-edited .env or YAML produces:
# nothing but whitespace (' ', a tab), or an id with whitespace around it (' U888 ', 'U999\n').
#
# TODAY'S RULE has no special case for them, and that is what is stated: the text is the
# account, character for character, and ONLY the empty IB_ACCOUNT means "none given" (what
# compose forwards when .env names no account). No gateway manages an account by such a name,
# so the trader's pin refuses to start. Trimming the variable, trimming the file's account,
# or reading a blank variable as "none given" - the MODE's account is then selected - each
# turn that refusal into a service running on an account that is not the text anybody wrote.
# Before these were added only CrossHair, a manual-stage gate, reported the three reliably.

# Every character str.strip() removes, ASCII and not.
BLANK = SPACE + '\x1c\x1d\x1e\x1f\x85\xa0' + ''.join(map(chr, (
    0x1680, *range(0x2000, 0x200b), 0x2028, 0x2029, 0x202f, 0x205f, 0x3000)))
WELL_FORMED = ['DU222', 'U888', 'F123', 'du1', 'DU111', 'DF7', 'U999', 'I5']
_blank = st.text(alphabet=BLANK, min_size=1, max_size=3)
# Nothing but whitespace, or an id with whitespace on at least one side.
written_badly = st.one_of(
    _blank,
    st.builds(lambda before, account, after: before + account + after,
              _blank, st.sampled_from(WELL_FORMED), st.text(alphabet=BLANK, max_size=2)),
    st.builds(lambda account, after: account + after, st.sampled_from(WELL_FORMED), _blank))
as_written = st.one_of(st.just(''), st.sampled_from(WELL_FORMED), written_badly)


@pytest.fixture(scope='module')
def scratch(tmp_path_factory):
    return tmp_path_factory.mktemp('as_written')


class TestAnAccountIsActedOnExactlyAsWritten:
    @given(mode=st.sampled_from(['paper', 'live']), mode_named_by=st.sampled_from(['the file', 'TRADING_MODE']),
           ib_account=st.one_of(st.none(), as_written), accounts=st.tuples(as_written, as_written))
    @settings(max_examples=600, deadline=None)
    def test_the_identity_names_the_account_as_written_whatever_whitespace_it_holds(
            self, mode, mode_named_by, ib_account, accounts):
        """For ALL accounts - blank and padded ones included - in the variable and in the
        file: the rule written out at the top (a NON-EMPTY IB_ACCOUNT, else the file's
        account for the mode), with nothing trimmed and no blank text read as "none given"."""
        document = {'ib_paper_account': accounts[0], 'ib_live_account': accounts[1],
                    'ib_paper_port': PAPER_PORT, 'ib_live_port': LIVE_PORT}
        env = {}
        if mode_named_by == 'the file':
            document['trading_mode'] = mode
        else:
            env['TRADING_MODE'] = mode
        if ib_account is not None:
            env['IB_ACCOUNT'] = ib_account
        expected = todays_identity(document.get('trading_mode'), env.get('TRADING_MODE'), ib_account, None, accounts)
        assert expected is not REFUSED and tuple(resolve_identity(document, env)) == expected

    @pytest.mark.parametrize('mode, in_the_file, ib_account, account', [
        pytest.param('live', 'U999', ' ', ' ', id='IB_ACCOUNT is one space'),
        pytest.param('paper', 'DU111', '\t', '\t', id='IB_ACCOUNT is a tab'),
        pytest.param('paper', 'DU111', ' U888 ', ' U888 ', id='IB_ACCOUNT has a space on either side'),
        pytest.param('paper', ' DU111 ', None, ' DU111 ', id='the paper account in the file has a space on either side'),
        pytest.param('live', 'U999\n', None, 'U999\n', id='the live account in the file ends with a newline'),
        pytest.param('live', 'U999\n', '', 'U999\n', id='the same beside the EMPTY IB_ACCOUNT compose forwards'),
        # the accounts CrossHair answered the three wrong rules with
        pytest.param('live', 'U999', '\x85', '\x85', id='IB_ACCOUNT is a next-line character'),
        pytest.param('paper', 'DU111', chr(0x3000), chr(0x3000), id='IB_ACCOUNT is an ideographic space'),
        pytest.param('live', '\x00\x1c', None, '\x00\x1c', id='the live account in the file ends with a file separator'),
    ])
    def test_each_of_these_is_the_account_character_for_character(self, mode, in_the_file, ib_account, account):
        """Pinned by name: blank and padded accounts of the kind the three wrong rules were
        answered with."""
        document = {'trading_mode': mode, f'ib_{mode}_account': in_the_file}
        env = {} if ib_account is None else {'IB_ACCOUNT': ib_account}
        assert resolve_identity(document, env).account == account

    @given(mode=st.sampled_from(['paper', 'live']), written=written_badly,
           written_in=st.sampled_from(['IB_ACCOUNT', "the file's account for the mode", 'the variable of that key']))
    @settings(max_examples=150, deadline=None)
    def test_a_trader_never_starts_on_an_account_other_than_the_text_that_was_written(
            self, scratch, mode, written, written_in):
        """Through the real Container and the real Trader, for ALL accounts written badly:
        the text reaches the trader as it was written, and the real pin refuses a gateway
        that manages every account it could have been meant for - the id inside the
        whitespace and both of the file's own. Nothing is repaired on the way."""
        document = yaml.safe_load(BASE_YAML)
        document.update(trading_mode=mode, duckdb_path=str(scratch / 'mmr.duckdb'),
                        history_duckdb_path=str(scratch / 'history.duckdb'))
        key, env = f'ib_{mode}_account', {}
        if written_in == 'IB_ACCOUNT':
            env['IB_ACCOUNT'] = written
        elif written_in == 'the variable of that key':
            env[key.upper()] = written
        else:
            document[key] = written
        path = scratch / 'trader.yaml'
        path.write_text(yaml.safe_dump(document))
        with pytest.MonkeyPatch.context() as patch:
            for name in _configuration_environment():
                patch.delenv(name, raising=False)
            for name, value in env.items():
                patch.setenv(name, value)
            container = Container(str(path))
            trader = container.resolve(Trader, simulation=False)
        assert container.config()['ib_account'] == container.typed_config().ib.account == written
        assert trader.ib_account == written
        meant_for = sorted({written.strip(), PAPER_ACCOUNT, LIVE_ACCOUNT} - {''})
        with pytest.raises(AccountNotPinnedError):
            trader._assert_account_pinned(meant_for)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# An account that is not there: the mode's own account missing, an `ib_account` in the file
# ═════════════════════════════════════════════════════════════════════════════════════════════
# Everything above writes BOTH per-mode accounts into the file and never an `ib_account` key.
# So two shapes an ordinary trader.yaml has were never presented to the rule:
#
#   * the mode's OWN account is missing - no `ib_paper_account` line, the line with no value
#     (`ib_paper_account:`), or the empty text the shipped template has (`ib_paper_account: ''`)
#     - while the other mode's account is configured. A paper-only install is exactly this
#     file for the live mode.
#   * the file has an `ib_account` key - the name of the variable and of the Trader's own
#     parameter, the natural thing to write by hand - beside IB_ACCOUNT, or beside a mode that
#     has no account.
#
# TODAY'S RULE, and what is stated: the identity names the mode's OWN account, or a non-empty
# IB_ACCOUNT, or NO account - and with none the trader's pin refuses to start. It never names
# the other mode's account and never the file's `ib_account`.
#
# No test above presents either shape. Three wrong rules were therefore held by nothing in
# this file, and elsewhere only by one differential property on the few such files it
# happened to draw (in review two of the three passed whole runs of every test, with deal's
# contracts on and off): the LIVE account selected in paper mode when the paper account is
# missing; the file's `ib_account` beating the IB_ACCOUNT variable; and a Container that
# hands the Trader the file's `ib_account` when the mode has no account - an account nobody
# selected, which the pin then ACCEPTS if the gateway manages it.

class _NotInTheFile:
    def __repr__(self) -> str:
        return 'NOT_IN_THE_FILE'


NOT_IN_THE_FILE = _NotInTheFile()
# One account key of the file: the line absent, the line with no value (None), or any text.
in_the_file = st.one_of(st.just(NOT_IN_THE_FILE), st.none(), as_written)


def _stated_by_the_file(written) -> str:
    """The account a file states under one key: none ('') when the line is absent or has no
    value, else the text."""
    return '' if written is NOT_IN_THE_FILE or written is None else written


class TestAModeNeverGetsAnAccountThatIsNotItsOwn:
    @given(mode=st.sampled_from(['paper', 'live']), mode_named_by=st.sampled_from(['the file', 'TRADING_MODE']),
           paper=in_the_file, live=in_the_file, ib_account_in_the_file=in_the_file,
           ib_account=st.one_of(st.none(), as_written))
    # Tried in every run, not only when drawn - the inputs the three wrong rules are wrong on:
    @example(mode='paper', mode_named_by='the file', paper=NOT_IN_THE_FILE, live='U999',
             ib_account_in_the_file=NOT_IN_THE_FILE, ib_account=None)
    @example(mode='paper', mode_named_by='TRADING_MODE', paper=None, live='U999',
             ib_account_in_the_file=NOT_IN_THE_FILE, ib_account='')
    @example(mode='live', mode_named_by='the file', paper='DU111', live=NOT_IN_THE_FILE,
             ib_account_in_the_file=NOT_IN_THE_FILE, ib_account=None)
    @example(mode='live', mode_named_by='TRADING_MODE', paper='DU111', live=None,
             ib_account_in_the_file=NOT_IN_THE_FILE, ib_account='')
    @example(mode='paper', mode_named_by='the file', paper='DU111', live='U999',
             ib_account_in_the_file='U_STATED', ib_account='U888')
    @example(mode='live', mode_named_by='the file', paper='DU111', live='U999',
             ib_account_in_the_file='DU_STATED', ib_account='DU222')
    @example(mode='live', mode_named_by='the file', paper='DU111', live='U999',
             ib_account_in_the_file='', ib_account='U888')
    @example(mode='paper', mode_named_by='the file', paper=None, live='U999',
             ib_account_in_the_file='DU_STATED', ib_account=None)
    @example(mode='live', mode_named_by='TRADING_MODE', paper='DU111', live=NOT_IN_THE_FILE,
             ib_account_in_the_file='U_STATED', ib_account='')
    @settings(max_examples=800, deadline=None)
    def test_the_identity_names_the_modes_own_account_or_ib_account_or_none(
            self, mode, mode_named_by, paper, live, ib_account_in_the_file, ib_account):
        """For ALL files in which each mode's account is absent, written with no value, or
        any text, and which may also hold an ``ib_account`` of any text or none - and for
        IB_ACCOUNT unset, empty or any text: the rule written out at the top, in which a mode
        whose account the file does not state has NO account. Never the other mode's, and
        never the file's ``ib_account``."""
        document = {'ib_paper_port': PAPER_PORT, 'ib_live_port': LIVE_PORT}
        for key, written in (('ib_paper_account', paper), ('ib_live_account', live),
                             ('ib_account', ib_account_in_the_file)):
            if written is not NOT_IN_THE_FILE:
                document[key] = written
        env = {}
        if mode_named_by == 'the file':
            document['trading_mode'] = mode
        else:
            env['TRADING_MODE'] = mode
        if ib_account is not None:
            env['IB_ACCOUNT'] = ib_account
        accounts = (_stated_by_the_file(paper), _stated_by_the_file(live))
        expected = todays_identity(document.get('trading_mode'), env.get('TRADING_MODE'), ib_account, None, accounts)
        assert expected is not REFUSED and tuple(resolve_identity(document, env)) == expected

    @pytest.mark.parametrize('document, env, account', [
        pytest.param({'trading_mode': 'paper', 'ib_live_account': 'U999'}, {}, '',
                     id='paper: no paper account line, the live account configured'),
        pytest.param({'trading_mode': 'paper', 'ib_paper_account': None, 'ib_live_account': 'U999'}, {}, '',
                     id='paper: the paper account written with no value'),
        pytest.param({'trading_mode': 'live', 'ib_paper_account': 'DU111'}, {}, '',
                     id='live: no live account line, the paper account configured'),
        pytest.param({'trading_mode': 'live', 'ib_paper_account': 'DU111', 'ib_live_account': None}, {}, '',
                     id='live: the live account written with no value'),
        pytest.param({'trading_mode': 'paper', 'ib_paper_account': '', 'ib_live_account': 'U999'}, {}, '',
                     id='paper: the paper account empty'),
        pytest.param({'trading_mode': 'live', 'ib_paper_account': 'DU111', 'ib_live_account': ''}, {}, '',
                     id='live: the live account empty, as the shipped template has it'),
        pytest.param({'ib_live_account': 'U999'}, {'TRADING_MODE': 'paper', 'IB_ACCOUNT': ''}, '',
                     id='TRADING_MODE=paper and the EMPTY IB_ACCOUNT compose forwards, no paper account'),
        pytest.param({'ib_paper_account': 'DU111', 'ib_live_account': None}, {'TRADING_MODE': 'live', 'IB_ACCOUNT': ''}, '',
                     id='TRADING_MODE=live and the EMPTY IB_ACCOUNT, the live account written with no value'),
        pytest.param({'trading_mode': 'paper', 'ib_account': 'U_STATED', 'ib_paper_account': 'DU111',
                      'ib_live_account': 'U999'}, {'IB_ACCOUNT': 'U888'}, 'U888',
                     id='paper: IB_ACCOUNT beside an ib_account in the file'),
        pytest.param({'trading_mode': 'live', 'ib_account': 'DU_STATED', 'ib_paper_account': 'DU111',
                      'ib_live_account': 'U999'}, {'IB_ACCOUNT': 'U888'}, 'U888',
                     id='live: IB_ACCOUNT beside an ib_account in the file'),
        pytest.param({'trading_mode': 'live', 'ib_account': None, 'ib_paper_account': 'DU111',
                      'ib_live_account': 'U999'}, {'IB_ACCOUNT': 'DU222'}, 'DU222',
                     id='live: IB_ACCOUNT beside an ib_account with no value'),
        pytest.param({'trading_mode': 'paper', 'ib_account': 'U_STATED', 'ib_paper_account': 'DU111',
                      'ib_live_account': 'U999'}, {}, 'DU111',
                     id='paper: an ib_account in the file beside the paper account'),
        pytest.param({'trading_mode': 'paper', 'ib_account': 'DU_STATED', 'ib_live_account': 'U999'}, {}, '',
                     id='paper: an ib_account in the file and no paper account'),
        pytest.param({'trading_mode': 'live', 'ib_account': 'U_STATED', 'ib_paper_account': 'DU111',
                      'ib_live_account': None}, {'IB_ACCOUNT': ''}, '',
                     id='live: an ib_account in the file, the live account with no value, the EMPTY IB_ACCOUNT'),
    ])
    def test_each_of_these_names_the_modes_own_account_or_ib_account_or_none(self, document, env, account):
        """Pinned by name: one of each shape the three wrong rules are wrong on, in both
        modes."""
        assert resolve_identity(document, env).account == account

    @given(mode=st.sampled_from(['paper', 'live']),
           paper=st.one_of(st.just(NOT_IN_THE_FILE), st.none(), st.sampled_from(['', 'DU111', 'DF7', 'DU222'])),
           live=st.one_of(st.just(NOT_IN_THE_FILE), st.none(), st.sampled_from(['', 'U999', 'I5', 'U888'])),
           ib_account_in_the_file=st.one_of(st.just(NOT_IN_THE_FILE), st.none(), st.sampled_from(WELL_FORMED),
                                            written_badly),
           ib_account=st.one_of(st.none(), st.just(''), st.sampled_from(WELL_FORMED)))
    @example(mode='paper', paper=NOT_IN_THE_FILE, live='U999', ib_account_in_the_file=NOT_IN_THE_FILE, ib_account=None)
    @example(mode='paper', paper=None, live='DU222', ib_account_in_the_file=NOT_IN_THE_FILE, ib_account='')
    @example(mode='live', paper='DU111', live=NOT_IN_THE_FILE, ib_account_in_the_file=NOT_IN_THE_FILE, ib_account=None)
    @example(mode='live', paper='U888', live=None, ib_account_in_the_file=NOT_IN_THE_FILE, ib_account='')
    @example(mode='paper', paper='DU111', live='U999', ib_account_in_the_file='DF7', ib_account='DU222')
    @example(mode='live', paper='DU111', live='U999', ib_account_in_the_file='I5', ib_account='U888')
    @example(mode='paper', paper=None, live='U999', ib_account_in_the_file='DU222', ib_account='')
    @example(mode='live', paper='DU111', live=NOT_IN_THE_FILE, ib_account_in_the_file='U888', ib_account=None)
    @example(mode='live', paper='DU111', live='', ib_account_in_the_file=NOT_IN_THE_FILE, ib_account=None)
    @example(mode='paper', paper='', live='U999', ib_account_in_the_file='DU222', ib_account='')
    @settings(max_examples=200, deadline=None)
    def test_a_trader_is_never_built_on_an_account_that_is_not_its_modes_own_or_ib_account(
            self, scratch, mode, paper, live, ib_account_in_the_file, ib_account):
        """Through the real Container and the real Trader, for ALL such files and for
        IB_ACCOUNT unset, empty or an id: the account the Container resolves - in the dict
        constructors are filled from and in the typed config - and the account the Trader is
        built with are the rule's: the mode's own, or IB_ACCOUNT, or none.

        And with none, the service does not start: the real pin refuses a gateway that
        manages EVERY account the file names - the other mode's and the file's
        ``ib_account`` among them - so there is no account it could go on to trade."""
        document = yaml.safe_load(BASE_YAML)
        del document['ib_paper_account'], document['ib_live_account']
        document.update(trading_mode=mode, duckdb_path=str(scratch / 'mmr.duckdb'),
                        history_duckdb_path=str(scratch / 'history.duckdb'))
        for key, written in (('ib_paper_account', paper), ('ib_live_account', live),
                             ('ib_account', ib_account_in_the_file)):
            if written is not NOT_IN_THE_FILE:
                document[key] = written
        expected = todays_identity(mode, None, ib_account, None,
                                   (_stated_by_the_file(paper), _stated_by_the_file(live)))
        assert expected is not REFUSED
        account = expected[1]
        path = scratch / 'trader.yaml'
        path.write_text(yaml.safe_dump(document))
        with pytest.MonkeyPatch.context() as patch:
            for name in _configuration_environment():
                patch.delenv(name, raising=False)
            if ib_account is not None:
                patch.setenv('IB_ACCOUNT', ib_account)
            container = Container(str(path))
            trader = container.resolve(Trader, simulation=False)
        assert container.config()['ib_account'] == container.typed_config().ib.account == account
        assert trader.ib_account == account
        if account == '':
            named = {text for text in (paper, live, ib_account_in_the_file) if isinstance(text, str)}
            named |= {text.strip() for text in named}
            with pytest.raises(AccountNotPinnedError, match='no ib_account configured'):
                trader._assert_account_pinned(sorted(named - {''}))


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The executor past the lattice: built from the mode, and from nothing else
# ═════════════════════════════════════════════════════════════════════════════════════════════
# The lattice gives IB_ACCOUNT four values - unset, empty, one D id, one U id - PAPER_TRADING
# three, and every file both accounts. An executor that believes paper when IB_ACCOUNT is BLANK,
# or holds a padded or lower-case D id, or when the live account's variable is empty, or when
# the file names no live account, gives the right answer in every one of its cells.
#
# TODAY'S RULE, and what is stated for all of them: an executor is built for paper exactly when
# the mode its runtime was GIVEN is the word `paper` - TRADING_MODE as typed when the variable
# is set, else the file's mode normalised. (`Paper` in the variable is paper to the trader and
# not to the executor, which then asks for the live arm: the fail-closed direction.) No account,
# port or flag - in a variable or in the file - is part of it.
#
# And the harm BUG-86 names stays away without the lattice's well-formed ids: with PAPER_TRADING
# out of the picture, no executor believes paper beside a trader that can start on an account
# that is not a paper account - whatever IB_ACCOUNT holds and whatever the file's accounts are.

@pytest.fixture(scope='module')
def workshop(tmp_path_factory):
    """A scratch directory whose trading database is held open for as long as the module runs
    (why: ``resolve_each_cell_by_itself``). Every example below runs the real ``connect()``."""
    root = tmp_path_factory.mktemp('executors')
    with contextlib.closing(duckdb.connect(os.path.realpath(root / 'mmr.duckdb'))):
        yield root


_executors_built = itertools.count(1)


def built_from(root, document: dict, env: dict) -> tuple:
    """(the Trader, the runtime, the executor its real ``connect()`` built) for a file that
    states ``document`` on top of the keys every service needs, in the environment ``env``."""
    whole = yaml.safe_load(BASE_YAML)
    del whole['ib_paper_account'], whole['ib_live_account']
    whole.update(duckdb_path=str(root / 'mmr.duckdb'), history_duckdb_path=str(root / 'history.duckdb'))
    whole.update(document)
    path = root / 'trader.yaml'
    path.write_text(yaml.safe_dump(whole))
    with pytest.MonkeyPatch.context() as patch:
        for name in _configuration_environment():
            patch.delenv(name, raising=False)
        for name, value in env.items():
            patch.setenv(name, value)
        for name in ('RPCClient', 'RPCServer', 'MessageBusClient'):
            patch.setattr(runtime_module, name, _KeepsNothing)
        patch.setattr(runtime_module.bus, 'StrategyServiceApi', _KeepsNothing)
        container = Container(str(path))
        trader = container.resolve(Trader, simulation=False)
        runtime = container.resolve(StrategyRuntime)
        runtime.connect()
    if next(_executors_built) % 32 == 0:
        gc.collect()            # a runtime and its executor refer to each other; see above
    assert type(runtime.auto_executor) is AutoExecutor
    return trader, runtime, runtime.auto_executor


def _tried(**shape):
    """One input tried in EVERY run of the property below, written as what differs from: a
    live file with both accounts, read with nothing in the environment."""
    plain = dict(mode='live', case='lower', spelling='{}', named_by='the file', ib_account=None, paper_trading=None,
                 ib_server_port=None, paper='DU111', live='U999', ib_account_in_the_file=NOT_IN_THE_FILE,
                 paper_trading_in_the_file=NOT_IN_THE_FILE, per_mode_variables={})
    return example(**{**plain, **shape})


# ── what the property below draws for an account ─────────────────────────────────────────────
# (added in review - nothing above this line was edited)
#
# `as_written` - the empty text, eight ids of at most five characters (DU222 U888 F123 du1 DU111
# DF7 U999 I5) and whitespace around them - is what every property above draws, and what the
# one below drew until review. No account IBKR issues is among them: a paper account is `DU` and
# seven digits, a live one `U` and seven or eight (an advisor's, `DF` / `F`). So "for ANY text in
# IB_ACCOUNT" and "for ALL accounts" were said of eight texts, and an executor that RECOGNISES an
# account - one that believes paper when IB_ACCOUNT holds an id of the shape IBKR issues, live
# ids included - passed this file whole, and every other test that builds an executor. Built for
# real, TRADING_MODE=live, IB_SERVER_PORT=4003 and IB_ACCOUNT=U12345678 over a file that says
# paper - a live container whose .env pins its account - gave a trader on U12345678 whose pin
# passes, beside an executor that believed paper: the harm of BUG-86.
#
# The two names are bound AGAIN here, to everything they drew and four things more. The property
# below - whose own lines are as they were - therefore draws account ids as IBKR issues them, the
# same written badly, and any text a variable can hold: for IB_ACCOUNT, for the per-mode account
# variables and for the three account keys of the file. (An agent adds to this file and the owner
# edits it. The properties above took the first binding when they were defined, and draw exactly
# what they drew.) The ids themselves are also among the inputs tried in EVERY run, with the ports
# IB itself calls paper and live: the last block of `_tried` lines on the property.

# An account id as IBKR issues one. Made up: nobody's account.
issued_paper = st.from_regex(r'D[UF][0-9]{7}', fullmatch=True)          # DU1234567, an advisor's DF1234567
issued_live = st.from_regex(r'[UF][0-9]{7,8}', fullmatch=True)          # U1234567, U12345678, F1234567
# ... as a hand writes one into a .env or a YAML file: in lower case, with whitespace around it
issued_badly = st.builds(
    lambda before, account, lowered, after: before + (account.lower() if lowered else account) + after,
    st.text(alphabet=BLANK, max_size=2), st.one_of(issued_paper, issued_live), st.booleans(),
    st.text(alphabet=BLANK, max_size=2))
# Any text a variable can hold: an environment has no NUL character and no lone surrogate.
# (Written into a file by yaml.safe_dump, all of it reads back character for character.)
any_text = st.text(alphabet=st.characters(exclude_categories=('Cs',), exclude_characters='\x00'), max_size=12)

as_written = st.one_of(as_written, issued_paper, issued_live, issued_badly, any_text)     # all it drew, and four more
in_the_file = st.one_of(st.just(NOT_IN_THE_FILE), st.none(), as_written)


def handed_to(test) -> dict:
    """name -> the strategy ``@given`` was handed for it, as the test holds them now. (Hypothesis
    keeps them on the test's handle under a name of its own; were an upgrade to move it, this
    fails by name - it cannot pass on nothing.)"""
    return test.hypothesis._given_kwargs


# kind -> is this text one?  Each answered from the text alone, not by asking a strategy above.
KINDS_OF_ACCOUNT = {
    'a paper id as IBKR issues one': lambda text: re.fullmatch(r'DU[0-9]{7}', text) is not None,
    "an advisor's paper id": lambda text: re.fullmatch(r'DF[0-9]{7}', text) is not None,
    'a live id of seven digits': lambda text: re.fullmatch(r'U[0-9]{7}', text) is not None,
    'a live id of eight digits': lambda text: re.fullmatch(r'U[0-9]{8}', text) is not None,
    'an issued id in lower case': lambda text: re.fullmatch(r'd?u[0-9]{7,8}', text) is not None,
    'an issued id with whitespace around it':
        lambda text: text != text.strip() and re.fullmatch(r'D?U[0-9]{7,8}', text.strip()) is not None,
    'text that is no id at all, with a character outside ASCII':
        lambda text: len(text) > 5 and not text.isascii() and text == text.strip(),
    # ... and everything that was drawn until review
    'the empty text': lambda text: text == '',
    'one of the eight short ids': lambda text: text in WELL_FORMED,
    'nothing but whitespace': lambda text: text != '' and text.strip() == '',
    'a short id with whitespace around it': lambda text: text != text.strip() and text.strip() in WELL_FORMED,
}


class TestWhatIsDrawnForAnAccount:
    """So that the second binding cannot be taken out, moved below the property or emptied
    unnoticed: what the executor property IS HANDED draws each kind of account - for the
    variable, for the per-mode variables and for each account key of the file."""

    @pytest.mark.parametrize('kind', list(KINDS_OF_ACCOUNT))
    def test_each_kind_of_account_is_among_what_the_executor_property_draws(self, kind):
        is_one = KINDS_OF_ACCOUNT[kind]
        handed = handed_to(TestTheExecutorIsBuiltFromTheModeAndNothingElse
                           .test_for_any_accounts_ports_and_flags_the_executor_believes_what_its_mode_says)
        drawn_for = {'IB_ACCOUNT': handed['ib_account'], "the file's paper account": handed['paper'],
                     "the file's live account": handed['live'], "the file's ib_account": handed['ib_account_in_the_file']}
        for variable in ('IB_PAPER_ACCOUNT', 'IB_LIVE_ACCOUNT'):
            drawn_for[variable] = handed['per_mode_variables'].map(
                lambda variables, variable=variable: variables.get(variable, NOT_IN_THE_FILE))
        for where, strategy in drawn_for.items():
            # generation only: the first one drawn is enough, the smallest one is not needed
            found = find(strategy, lambda drawn: isinstance(drawn, str) and is_one(drawn), random=random.Random(20),
                         settings=settings(max_examples=20_000, database=None, deadline=None, phases=(Phase.generate,)))
            assert is_one(found), f'{kind}, for {where}'

    @given(account=st.one_of(issued_paper, issued_live))
    @settings(max_examples=200, deadline=None)
    def test_an_issued_id_is_of_the_length_and_kind_ibkr_issues(self, account):
        """What the two patterns generate, held to the shape by a route of its own: one or two
        capital letters, then seven digits - or eight, for a live id; and a paper id is
        exactly one that begins with D - the rule the trader's pin goes by."""
        letters, digits = account.rstrip('0123456789'), account.lstrip('DUF')
        assert letters + digits == account and letters in ('DU', 'DF', 'U', 'F')
        paper = letters in ('DU', 'DF')
        assert digits.isascii() and digits.isdigit() and len(digits) in ((7,) if paper else (7, 8))
        assert account.startswith('D') is paper


class TestTheExecutorIsBuiltFromTheModeAndNothingElse:
    @given(mode=st.sampled_from(['paper', 'live']),
           case=st.sampled_from(['lower', 'upper', 'capitalize']), spelling=st.sampled_from(['{}', ' {}', '{} ', '{}\t\n']),
           named_by=st.sampled_from(['the file', 'TRADING_MODE over a file that says the other mode', 'TRADING_MODE and the file']),
           ib_account=st.one_of(st.none(), as_written),
           paper_trading=st.one_of(st.none(), st.sampled_from(['true', 'false', 'True', 'FALSE', '1', '0', 'yes', 'no', 'on',
                                                               'off', ' true', 'false ', ''])),
           ib_server_port=st.one_of(st.none(), st.integers(min_value=1, max_value=65535).map(str)),
           paper=in_the_file, live=in_the_file, ib_account_in_the_file=in_the_file,
           paper_trading_in_the_file=st.sampled_from([NOT_IN_THE_FILE, True, False]),
           per_mode_variables=st.fixed_dictionaries({}, optional={'IB_PAPER_ACCOUNT': as_written, 'IB_LIVE_ACCOUNT': as_written}))
    # The executors that passed this file, and the nearest ones the lattice has no cell for:
    @_tried(ib_account='', named_by='TRADING_MODE and the file')        # what a live container has: compose's EMPTY IB_ACCOUNT
    @_tried(ib_account='DU222')                                         # a paper id in the variable, under live
    @_tried(ib_account='U888', mode='paper')                            # a live id in the variable, under paper
    @_tried(ib_account=' ')                                             # blank
    @_tried(ib_account=' DU222 ')                                       # a padded paper id
    @_tried(ib_account='du1')                                           # a lower-case one
    @_tried(ib_account='DU222\n', named_by='TRADING_MODE over a file that says the other mode')
    @_tried(per_mode_variables={'IB_LIVE_ACCOUNT': ''})                 # the live account's variable empty
    @_tried(per_mode_variables={'IB_PAPER_ACCOUNT': 'DU222', 'IB_LIVE_ACCOUNT': 'DU222'})
    @_tried(live=NOT_IN_THE_FILE)                                       # a paper-only file, started live
    @_tried(live=None, ib_account_in_the_file='DU_STATED')
    @_tried(paper='U999', live='DU111')                                 # the two accounts the wrong way round
    @_tried(paper_trading='true')                                       # the flag says paper, the mode live
    @_tried(paper_trading='false', mode='paper')
    @_tried(paper_trading_in_the_file=True)
    @_tried(ib_server_port='4004')                                      # the paper gateway's port, under live
    @_tried(ib_server_port='4003', mode='paper')
    @_tried(mode='paper', case='capitalize', named_by='TRADING_MODE and the file')      # `Paper` in the variable
    @_tried(mode='paper', case='capitalize')                                            # `Paper` in the file
    # Accounts of the length IBKR issues, and the ports IB itself calls paper and live (added in
    # review: see the note above TestWhatIsDrawnForAnAccount). The executors these are for:
    # one that believes paper when IB_ACCOUNT holds an issued id, of either kind or of the paper
    # kind only; when a per-mode variable or the file does; when the id is merely long, padded or
    # in lower case; when the port is TWS's or the gateway's own paper port - and one that stops
    # believing paper beside an issued live id or on a live port, the shape of a fix of BUG-86.
    @_tried(ib_account='DU1234567')                                     # a paper id, under live
    @_tried(ib_account='U12345678')                                     # a live id of eight digits, under live ...
    @_tried(ib_account='U12345678', ib_server_port='4003',              # ... as a live container has it whose .env pins
            named_by='TRADING_MODE over a file that says the other mode')               # its account, over a paper file
    @_tried(ib_account='U1234567')                                      # seven digits
    @_tried(ib_account='DF1234567')                                     # an advisor's paper id
    @_tried(ib_account=' DU1234567 ')                                   # padded
    @_tried(ib_account='du1234567')                                     # in lower case
    @_tried(ib_account='U12345678', mode='paper')                       # the live id under paper: built for paper all the same
    @_tried(ib_account='U12345678', mode='paper', paper_trading='false')        # ... and where two overrides meet (BUG-86)
    @_tried(per_mode_variables={'IB_PAPER_ACCOUNT': 'DU1234567'})       # the paper account's variable, under live
    @_tried(per_mode_variables={'IB_PAPER_ACCOUNT': 'DU1234567', 'IB_LIVE_ACCOUNT': 'U12345678'})
    @_tried(per_mode_variables={'IB_LIVE_ACCOUNT': 'U12345678'}, mode='paper')
    @_tried(paper='DU1234567', live='U12345678')                        # the file a deployment has, started live
    @_tried(paper='DU1234567', live='U12345678', mode='paper')          # ... and paper
    @_tried(paper='DU1234567', live='U12345678', ib_account_in_the_file='DU1234567')
    @_tried(ib_server_port='4002')                                      # the gateway's own paper port, under live
    @_tried(ib_server_port='7497')                                      # TWS's
    @_tried(ib_server_port='4001', mode='paper')                        # the gateway's own live port, under paper
    @_tried(ib_server_port='7496', mode='paper')                        # TWS's
    # ... and all three at once: the account, the port and the flag say one thing, the mode the other
    @_tried(ib_account='DU1234567', ib_server_port='4002', paper_trading='true')
    @_tried(ib_account='U12345678', ib_server_port='4001', paper_trading='false', mode='paper')
    @settings(max_examples=250, deadline=None)
    def test_for_any_accounts_ports_and_flags_the_executor_believes_what_its_mode_says(
            self, workshop, mode, case, spelling, named_by, ib_account, paper_trading, ib_server_port,
            paper, live, ib_account_in_the_file, paper_trading_in_the_file, per_mode_variables):
        """Through the real Container, Trader, StrategyRuntime and ``connect()``. For ALL
        accounts - blank, padded, of either kind, absent - in IB_ACCOUNT, in the per-mode
        variables and in the file; every accepted spelling of PAPER_TRADING; any port; and
        the mode named by the file, by TRADING_MODE or by both, in any casing with whitespace
        around it: the executor is built for paper exactly when the mode its runtime was given
        is the word ``paper``.

        And with PAPER_TRADING unset or empty, no executor believes paper beside a trader that
        can start - its real pin passes - on an account that is not a paper account."""
        spelt = spelling.format(getattr(mode, case)())
        other = 'live' if mode == 'paper' else 'paper'
        document, env = {}, dict(per_mode_variables)
        for key, written in (('ib_paper_account', paper), ('ib_live_account', live), ('ib_account', ib_account_in_the_file),
                             ('paper_trading', paper_trading_in_the_file)):
            if written is not NOT_IN_THE_FILE:
                document[key] = written
        if named_by == 'the file':
            document['trading_mode'] = spelt
        else:
            env['TRADING_MODE'] = spelt
            document['trading_mode'] = mode if named_by == 'TRADING_MODE and the file' else other
        for name, value in (('IB_ACCOUNT', ib_account), ('PAPER_TRADING', paper_trading), ('IB_SERVER_PORT', ib_server_port)):
            if value is not None:
                env[name] = value

        trader, runtime, executor = built_from(workshop, document, env)

        given_to_the_runtime = env.get('TRADING_MODE', mode)        # the variable as typed, else the mode normalised
        assert runtime.trading_mode == given_to_the_runtime
        assert executor.paper_trading is (given_to_the_runtime == 'paper'), (
            f'the runtime was given the mode {given_to_the_runtime!r}; its executor has paper_trading='
            f'{executor.paper_trading!r} (trader: account {trader.ib_account!r}, paper_trading={trader.paper_trading})')
        if not paper_trading:
            try:
                trader._assert_account_pinned([trader.ib_account])
                starts = True
            except AccountNotPinnedError:
                starts = False
            assert not (executor.paper_trading and starts and not trader.ib_account.startswith('D')), (
                f'an executor that believes paper beside a trader that starts on {trader.ib_account!r}')


# ═════════════════════════════════════════════════════════════════════════════════════════════
# What follows from the table, stated as the harm it prevents
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestNoModeIsGuessed:
    def test_a_stated_word_that_is_neither_mode_builds_nothing(self, real):
        """junk in the file, or an EMPTY variable: no Container, so no Trader, no runtime,
        no connection - whatever the other four inputs say."""
        for cell in CELLS:
            stated = cell.env['TRADING_MODE'] if cell.env['TRADING_MODE'] is not None else cell.yaml_mode
            if stated is not None and stated.strip().lower() not in ('paper', 'live'):
                assert real[cell.labels].refusal is not None, cell.labels
                assert real[cell.labels].trader is None and real[cell.labels].runtime is None

    def test_the_variable_decides_against_any_file(self, real):
        """TRADING_MODE=paper never resolves live and TRADING_MODE=live never paper, for
        every spelling in the file, junk included - the variable is what compose, the
        entrypoint and start_mmr.sh hand a service."""
        for cell in CELLS:
            if cell.env['TRADING_MODE'] in ('paper', 'live', 'Paper'):
                assert real[cell.labels].written_back[0] == cell.env['TRADING_MODE'].lower(), cell.labels

    def test_without_ib_account_each_mode_gets_its_own_account_and_never_the_others(self, real):
        for cell in CELLS:
            resolved = real[cell.labels]
            if resolved.refusal is None and not cell.env['IB_ACCOUNT']:
                mode, account, _, paper = resolved.written_back
                assert account == (PAPER_ACCOUNT if mode == 'paper' else LIVE_ACCOUNT), cell.labels
                assert paper is (mode == 'paper')


class TestTheTraderNeverContradictsItself:
    def test_a_trader_that_passes_its_pin_holds_an_account_of_the_kind_it_believes(self, real):
        """The trader's own belief and its own account: paper accounts start with D. Holds in
        every cell - the pin is the one check there is."""
        checked = 0
        for cell in CELLS:
            resolved = real[cell.labels]
            if resolved.refusal is None and resolved.pin_passes:
                account, _, paper = resolved.trader
                assert paper is account.startswith('D'), cell.labels
                checked += 1
        assert checked > 500

    def test_with_no_override_variable_the_executor_and_the_trader_agree(self, real):
        """The part of BUG-86's property that holds: with PAPER_TRADING and IB_ACCOUNT out of
        the picture, an executor built for paper sits beside a trader that believes paper on
        a paper account."""
        checked = 0
        for cell in CELLS:
            resolved = real[cell.labels]
            if resolved.refusal is None and cell.env['PAPER_TRADING'] is None and not cell.env['IB_ACCOUNT']:
                account, _, paper = resolved.trader
                if resolved.executor_paper:
                    assert paper and account == PAPER_ACCOUNT and resolved.pin_passes, cell.labels
                    checked += 1
        assert checked > 20

    def test_an_executor_believes_paper_beside_a_trader_on_a_live_account_in_no_cell_not_even_where_two_overrides_met(
            self, real):
        """BUG-86 was 27 cells wide until owner decision 14a, and this test pinned exactly
        those: PAPER_TRADING=false, so that the trader believed live and its pin accepted a U
        account, and IB_ACCOUNT naming one - under a runtime that was given the word
        ``paper``. PAPER_TRADING is no longer read: in those 27 cells the trader holds the
        paper flag of its mode and its pin REFUSES the U account. In no cell at all does an
        executor that believes paper sit beside a trader that starts on an account that is
        not a paper account. Read from every cell's OWN executor, an executor that believes
        paper for any further reason adds a cell here."""
        beside_a_live_trader = {cell.labels for cell in CELLS
                                if real[cell.labels].refusal is None
                                and real[cell.labels].executor_paper
                                and real[cell.labels].pin_passes
                                and not real[cell.labels].trader[0].startswith('D')}
        two_overrides_met = {cell.labels for cell in CELLS
                             if cell.env['PAPER_TRADING'] == 'false' and cell.env['IB_ACCOUNT'] == 'U888'
                             and (cell.env['TRADING_MODE'] == 'paper'
                                  or (cell.env['TRADING_MODE'] is None and cell.yaml_mode in ('paper', 'Paper')))}
        assert len(two_overrides_met) == 27
        for labels in two_overrides_met:
            account, _, paper = real[labels].trader
            assert (account, paper, real[labels].pin_passes) == ('U888', True, False), labels
        assert not beside_a_live_trader, f'{len(beside_a_live_trader)} cells, e.g. {sorted(beside_a_live_trader)[:5]}'


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 3. What must hold and does not, yet
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestWhatMustHoldAndDoesNotYet:
    def test_an_executor_built_for_paper_implies_the_traders_account_is_a_paper_account(self, real):
        """For ALL combinations of the five inputs: if the trader can start (its pin passes)
        on an account that is not a paper account, no executor resolved from the same file
        and environment believes it is trading paper."""
        offending = [cell.labels for cell in CELLS
                     if real[cell.labels].refusal is None
                     and real[cell.labels].executor_paper
                     and real[cell.labels].pin_passes
                     and not real[cell.labels].trader[0].startswith('D')]
        assert not offending, f'{len(offending)} cells, e.g. {offending[:3]}'

    @pytest.mark.parametrize('yaml_label', ['absent', 'null'])
    @pytest.mark.xfail(strict=True, reason='BUG-87 (decision needed: 15): with no trading_mode line, or the key with '
                                           'no value, and no TRADING_MODE in the environment, the mode defaults to '
                                           'live: the LIVE account and port are selected')
    def test_an_absent_or_null_mode_never_selects_the_live_account(self, real, yaml_label):
        """A missing or unreadable mode never selects real money: the service refuses, or
        resolves the paper account and port."""
        selected_live = []
        for cell in CELLS:
            if cell.labels[0] == yaml_label and cell.env['TRADING_MODE'] is None:
                resolved = real[cell.labels]
                if resolved.refusal is None and resolved.written_back[0] != 'paper':
                    selected_live.append((cell.labels, resolved.written_back))
        assert not selected_live, f'{len(selected_live)} cells, e.g. {selected_live[:2]}'


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 4. The two start instants: what the executor asks the trader before an opening
#    (added 2026-12-15 with owner decision 14a - nothing above this line was edited)
# ═════════════════════════════════════════════════════════════════════════════════════════════
# Everything above resolves both services from ONE file and ONE environment, so it cannot say
# the harm it opens with - "an executor that believes it is paper beside a trader pinned to a
# live account" - for two processes started at two instants, each from an environment of its
# own. The lattice has no cell for that. Since decision 14a ("live rules unless the trader
# states a paper account AND the executor's mode is paper ... unreadable identity refuses
# opens, never a close") the executor asks the trader (`get_trading_identity`) before each
# opening, and what must hold is stated here:
#
#   a. Over the pure rule, exhaustively: for ALL statements a trader can make - and the ones
#      it cannot - and both executor modes, `opening_rules` answers `paper` only when the
#      executor's own mode is paper AND the statement is whole AND its mode is exactly `paper`
#      AND its account is a paper account; `unreadable` for everything that is not a whole,
#      self-consistent statement; never `paper` beside mode `live` or an account that is not
#      a paper account.
#   b. Through the real AutoExecutor, for drawn statements, modes, arming and `paper_only`: a
#      BUY reaches `propose` only if (paper rules) or (live rules, armed, and the strategy is
#      not `paper_only`); it reaches nothing when the trader states nothing that can be read.
#   c. The other half: for ALL drawn statements, unreadable ones included, a SELL of an
#      attributed holding reaches the broker exactly as it does beside a paper trader, and
#      the trader is not asked.

import tempfile                                                         # noqa: E402

import pandas as pd                                                     # noqa: E402
from hypothesis import HealthCheck                                      # noqa: E402

from review.test_review_strategy_contract import LifecycleSDK, TS, make_work   # noqa: E402
from trader.objects import Action                                       # noqa: E402
from trader.trading.signal_decision import opening_rules                # noqa: E402

OWNER, CONID = 'orb_test', 1111

MODES = ['paper', 'live', 'Paper', 'PAPER', ' paper', '', None, 7, True]
FLAGS = [True, False, None, 1, 0, 'true', 'True']
ACCOUNTS = ['DU1234567', 'DF1234567', 'U12345678', 'F1234567', 'du1234567', ' DU1234567', '', None, 7]
BOOTS = ['0123456789abcdef0123456789abcdef', '', None]
FIELDS = ('account', 'paper_account', 'mode', 'boot_id')


def every_statement():
    """Every mapping of the four fields over the values above, each of them with one field
    missing, and four things that are not mappings."""
    for account, flag, mode, boot in itertools.product(ACCOUNTS, FLAGS, MODES, BOOTS):
        whole = {'account': account, 'paper_account': flag, 'mode': mode, 'boot_id': boot}
        yield whole
        for field in FIELDS:
            yield {key: value for key, value in whole.items() if key != field}
    yield from (None, [], 'paper', 7)


def states_paper(statement) -> bool:
    """The statement of a paper trader, said without the function under test: the four fields,
    mode the word ``paper``, an account that is text beginning with D, the flag True, a boot."""
    return (isinstance(statement, dict) and set(statement) == set(FIELDS)
            and statement['mode'] == 'paper' and statement['paper_account'] is True
            and isinstance(statement['account'], str) and statement['account'].startswith('D')
            and isinstance(statement['boot_id'], str) and statement['boot_id'] != '')


def states_live_readably(statement) -> bool:
    """A whole statement that is not a paper trader's: mode ``live``, or an account that is
    not a paper account - said consistently (the flag is what the account's first letter says)."""
    if not (isinstance(statement, dict) and set(statement) == set(FIELDS)):
        return False
    account, flag, mode, boot = (statement[field] for field in FIELDS)
    if not (isinstance(account, str) and account and isinstance(boot, str) and boot):
        return False
    if type(flag) is not bool or flag is not account.startswith('D'):
        return False
    return type(mode) is str and mode in ('paper', 'live') and not (mode == 'paper' and flag)


class TestTheRuleOverEveryStatement:
    def test_paper_rules_need_the_executors_mode_the_traders_mode_and_the_traders_account(self):
        counted = {'paper': 0, 'live': 0, 'unreadable': 0}
        for own, statement in itertools.product((True, False), every_statement()):
            rules, why = opening_rules(own, statement)
            counted[rules] += 1
            expected = ('paper' if own and states_paper(statement)
                        else 'live' if states_paper(statement) or states_live_readably(statement)
                        else 'unreadable')
            assert rules == expected, (own, statement, rules, why)
            assert isinstance(why, str) and why
        assert counted['paper'] == 2 and counted['live'] > 10 and counted['unreadable'] > 10_000

    def test_never_paper_rules_beside_a_trader_that_states_live_or_a_live_account_or_nothing(self):
        for own, statement in itertools.product((True, False), every_statement()):
            rules, _ = opening_rules(own, statement)
            if rules != 'paper':
                continue
            assert own is True
            assert statement['mode'] == 'paper' and statement['paper_account'] is True
            assert statement['account'].startswith('D')


# ── through the real executor ────────────────────────────────────────────────────────────────

class StatedTrader(LifecycleSDK):
    def __init__(self, statement):
        super().__init__()
        self.statement = statement
        self.identity_reads = 0

    def trading_identity(self, timeout=2.0):
        self.identity_reads += 1
        if self.statement == 'raises':
            raise TimeoutError('no reply')
        return dict(self.statement) if isinstance(self.statement, dict) else self.statement


PAPER = {'account': 'DU1234567', 'paper_account': True, 'mode': 'paper', 'boot_id': 'b' * 32}
statements = st.one_of(
    st.just(PAPER),
    st.sampled_from(['raises', None, 'paper', [], {}]),
    st.fixed_dictionaries({
        'account': st.sampled_from(['DU1234567', 'DF1234567', 'U12345678', 'F1234567', '', 'du1234567']),
        'paper_account': st.sampled_from([True, False, None, 1]),
        'mode': st.sampled_from(['paper', 'live', 'Paper', '']),
        'boot_id': st.sampled_from(['b' * 32, 'c' * 32, '']),
    }),
    st.fixed_dictionaries({'account': st.just('DU1234567'), 'paper_account': st.just(True), 'mode': st.just('paper')}),
)


def _executor(trader, own_paper, armed):
    patch = pytest.MonkeyPatch()
    patch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    patch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
    if armed:
        patch.setenv(AutoExecutor.LIVE_ARM_ENV, '1')
    else:
        patch.delenv(AutoExecutor.LIVE_ARM_ENV, raising=False)
    patch.setattr(AutoExecutor, '_now_utc',
                  lambda self: (TS.tz_localize('UTC') + pd.Timedelta(seconds=70)).to_pydatetime())
    directory = tempfile.TemporaryDirectory()
    ex = AutoExecutor(f'{directory.name}/state.duckdb', paper_trading=own_paper, cooldown_seconds=300,
                      sdk_factory=lambda: trader)
    ex._reconciled = True
    return ex, patch, directory


class TestThroughTheRealExecutor:
    @given(statement=statements, own_paper=st.booleans(), armed=st.booleans(), paper_only=st.booleans())
    @settings(max_examples=60, deadline=None, suppress_health_check=list(HealthCheck))
    def test_an_open_reaches_propose_only_under_paper_rules_or_live_rules_armed_and_not_paper_only(
            self, statement, own_paper, armed, paper_only):
        trader = StatedTrader(statement)
        ex, patch, directory = _executor(trader, own_paper, armed)
        try:
            ex._process_signal(make_work(quantity=140, paper_only=paper_only))
        finally:
            patch.undo()
            directory.cleanup()
        paper_rules = own_paper and states_paper(statement)
        live_rules = not paper_rules and (states_paper(statement) or states_live_readably(statement))
        may_open = paper_rules or (live_rules and armed and not paper_only)
        opened = [call['action'] for call in trader.propose_calls]
        assert opened == (['BUY'] if may_open else []), (statement, own_paper, armed, paper_only)
        assert len(trader.approve_calls) == len(opened)
        if not (states_paper(statement) or states_live_readably(statement)):
            assert opened == [], 'an open beside a trader that states nothing that can be read'

    @given(statement=statements)
    @settings(max_examples=40, deadline=None, suppress_health_check=list(HealthCheck))
    def test_a_sell_of_an_attributed_holding_reaches_the_broker_as_it_does_beside_a_paper_trader(self, statement):
        wires = []
        for stated in (PAPER, statement):
            trader = StatedTrader(PAPER)
            ex, patch, directory = _executor(trader, True, False)
            try:
                ex._process_signal(make_work(quantity=140))
                trader.statement = stated
                reads = trader.identity_reads
                ex._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
            finally:
                patch.undo()
                directory.cleanup()
            assert trader.identity_reads == reads, 'the trader was asked for its identity by a close'
            wires.append(([(call['action'], call['quantity'], call['symbol']) for call in trader.propose_calls],
                          list(trader.approve_calls), list(trader.cancel_calls),
                          [{key: value for key, value in call.items() if key != 'client_intent_id'}
                           for call in trader.protective_calls],
                          trader.broker.get(CONID)))
        assert wires[0] == wires[1]
        assert wires[0][0] == [('BUY', 140, 'WDS'), ('SELL', 140, 'WDS')] and wires[0][4] == 0
