"""Which account, port and mode a process resolves: every precedence rule by example, and the
whole lattice of mode inputs against the answers recorded before the rule was extracted.

WHY THIS FILE EXISTS (wave-2 register: gap G86, defects BUG-86 / BUG-87 / BUG-89)

    ``MMRConfig.from_yaml`` and the write-back in ``Container.__init__`` decide which IB account
    and port a service connects to and whether it believes it is trading paper. Before this
    file the suite called ``from_yaml`` 79 times and never with ``TRADING_MODE`` in the
    environment - the one input compose, the container entrypoint and ``start_services.sh`` all use -
    and built a ``Container`` 57 times, never with ``TRADER_CONFIG`` different from its argument.
    Eleven wrong implementations of the precedence passed every test that executed the code:
    the environment's mode ignored, an explicit path beating ``TRADER_CONFIG``, each write-back
    dropped, the paper flag written back inverted, the live account written back in every
    mode, the empty-variable rule flipped in either layer, YAML beating the environment.

WHAT IS HERE

    * One example per precedence rule, through the REAL ``MMRConfig.from_yaml``, the REAL
      ``Container`` and the REAL ``Trader`` / ``StrategyRuntime`` constructors - the way
      ``trader_service.py`` and ``strategy_service.py`` build them. Nothing is stubbed.
    * The lattice: (mode in the YAML) x TRADING_MODE x PAPER_TRADING x IB_ACCOUNT x
      IB_SERVER_PORT, 1,260 cells, each resolved through that same real path and compared with
      ``identity_lattice_14b.tsv``. Its ``identity`` column is the answers recorded at commit
      bb94882, BEFORE ``trader/trading/service_identity.py`` existed - the evidence that the
      extraction changed nothing; a difference names the cell - in every cell where something
      NAMES a mode. The 72 cells where nothing does (no ``trading_mode`` line or the key with
      no value, and TRADING_MODE unset) were recorded again with owner decision 14b
      (2026-12-13, "a mode that nothing names is paper"): each resolved live at bb94882 and
      is now, word for word, the cell with ``trading_mode: paper`` in the file. What the Trader and the runtime
      are BUILT with was recorded again with owner decision 14a (2026-12-15): PAPER_TRADING no
      longer replaces their paper flag, which moved 324 cells (every cell that resolves with
      PAPER_TRADING set against its mode) and no identity. Each cell is resolved BY ITSELF, under its
      own environment: its own Container, Trader and runtime, and its own ``connect()`` - so
      the ``executor paper=`` of a row is the flag of the executor built for that row (972 of
      them; until review 18 were built and the rest answered from memory, which hid every
      executor that reads IB_ACCOUNT).
    * Edge inputs the lattice does not have (a junk port, a mode that is not text, an account
      that is a number, or blank, or has whitespace around it), with the answers of the same
      commit written out.
    * Files that state only PART of the identity, or more than the rule reads (section 8b):
      the mode's own account missing - no line, the line with no value, or empty - beside
      the other mode's; a YAML ``ib_account`` beside the IB_ACCOUNT variable or beside a mode
      that has no account, and the same for ``ib_server_port``; a per-mode port with no
      value; a port that is no TCP port. And the lattice again with ``ib_account`` and
      ``ib_server_port`` in every file: no cell moves.

    Sections 1-8b pass on the unmodified code and are unchanged by the extraction. Section 9
    was added with the extracted module: the pure function against the same recorded table,
    cell by cell, and against an oracle of its own - the rule as config.py spelt it inline at
    bb94882, written out here WITH THAT COMMIT'S DEFAULTS and itself held to the recorded
    table - for every generated file and environment; and a property that the function,
    from_yaml and the Container's write-back can never disagree. Since decision 14b the
    oracle is asked through ``the_rule_since_decision_14b``: the frozen rule itself wherever
    something names a mode, and the frozen rule's answer for the same file with ``paper``
    written in it where nothing does (section 10 says the same through the real stack). The
    properties are in ``tests/invariants/test_service_identity.py``.

THE RECORDED TABLE IS NOT A SPEC. It pins what the code DOES, hazards included. (Until decision
14b an absent or null ``trading_mode`` was live: BUG-87.) When a deliberate change moves a cell, dump the new table
(``MMR_DUMP_IDENTITY_LATTICE=/some/file pytest tests/test_identity_precedence.py -k lattice``),
read the diff, and replace the file as a reviewed act.
"""
import contextlib
import gc
import inspect
import itertools
import os
from pathlib import Path

import deal
import duckdb
import pytest
import yaml
from hypothesis import example, given, settings
from hypothesis import strategies as st

import trader.strategy.strategy_runtime as runtime_module
from trader.config import IB_LIVE_PORT, IB_PAPER_PORT, IBConfig, MMRConfig
from trader.container import Container, ContainerResolutionError
from trader.strategy.auto_executor import AutoExecutor
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.service_identity import (
    DEFAULT_LIVE_PORT, DEFAULT_MODE, DEFAULT_PAPER_PORT, ServiceIdentity, normalise_mode, resolve_identity,
)
from trader.trading.trading_runtime import AccountNotPinnedError, Trader

RECORDED = Path(__file__).with_name('identity_lattice_14b.tsv')

# Deliberately not the unit fixture: two accounts of each kind (the YAML's and the
# environment's) and host-style ports in the YAML against the gateway container's in the
# environment, so no cell can be right by coincidence.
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

# ── the lattice ──────────────────────────────────────────────────────────────────────────────
# label -> the line(s) appended to the YAML / the value of the variable (None = not set).
YAML_MODE = {
    'absent': '',
    'null': 'trading_mode:\n',
    'paper': 'trading_mode: paper\n',
    'live': 'trading_mode: live\n',
    'Paper': 'trading_mode: Paper\n',
    ' live ': 'trading_mode: " live "\n',
    'junk': 'trading_mode: papr\n',
}
ENV_TRADING_MODE = {'unset': None, 'empty': '', 'paper': 'paper', 'live': 'live', 'Paper': 'Paper'}
ENV_PAPER_TRADING = {'unset': None, 'true': 'true', 'false': 'false'}
ENV_IB_ACCOUNT = {'unset': None, 'empty': '', 'D-id': 'DU222', 'U-id': 'U888'}
ENV_IB_SERVER_PORT = {'unset': None, 'paper-port': '4004', 'live-port': '4003'}
LATTICE_VARIABLES = (
    ('TRADING_MODE', ENV_TRADING_MODE),
    ('PAPER_TRADING', ENV_PAPER_TRADING),
    ('IB_ACCOUNT', ENV_IB_ACCOUNT),
    ('IB_SERVER_PORT', ENV_IB_SERVER_PORT),
)


def lattice_cells():
    """Every cell as (labels, yaml label, {variable: value or None}), in file order."""
    for labels in itertools.product(YAML_MODE, *(values for _, values in LATTICE_VARIABLES)):
        env = {name: values[label] for (name, values), label in zip(LATTICE_VARIABLES, labels[1:])}
        yield labels, labels[0], env


# 288 of the 1,260 cells are refused (an EMPTY TRADING_MODE whatever the file says; junk in the
# file with no variable to overrule it). The other 972 resolve: for each of them a Trader, a
# runtime and - by its own connect() - an executor are built.
RESOLVING_CELLS = 7 * 5 * 3 * 4 * 3 - 288


def _configuration_environment() -> frozenset:
    """Every variable either layer could read while building these objects: the upper-cased
    name of each YAML key ``from_yaml`` maps and of each constructor parameter
    ``Container.resolve`` fills. Cleared before every test so the developer's shell (or a
    service's) cannot decide an answer."""
    names = {key.upper() for key in MMRConfig()._FLAT_KEY_MAP}
    for cls in (Trader, StrategyRuntime):
        names |= {name.upper() for name in inspect.signature(cls.__init__).parameters if name != 'self'}
    return frozenset(names | {'TRADER_CONFIG', 'MMR_APPROVER_KEY', 'MMR_LINK_RECONNECT_PROBES',
                              'MASSIVE_API_KEY', 'TWELVEDATA_API_KEY'})


CONFIGURATION_ENVIRONMENT = _configuration_environment()


class Endpoint:
    """Stands in for the three endpoint classes ``connect()`` constructs - an RPC client, an RPC
    server, a message-bus client - and for the API object it hands the server. It is constructed
    the way they are (``RPCClient[TraderServiceApi](...)``) and keeps NOTHING it is given.

    A MagicMock stood here and remembered every call, among them ``StrategyServiceApi(self)``:
    each runtime, with its executor and the journal that executor holds open, stayed alive for
    as long as the test ran. Harmless for a handful; the lattice now builds 972 (``executor_paper``).
    """

    def __init__(self, *args, **kwargs):
        pass

    def __class_getitem__(cls, item):
        return cls


class Stack:
    """What the two services build, built the way they build it.

    trader_service.py:    container = Container.create(config); container.resolve(Trader, simulation=...)
    strategy_service.py:  container = Container.create(config); container.resolve(StrategyRuntime); .connect()

    ``Container(path)`` is ``Container.create(path)`` without the process-wide singleton.
    """

    #: connect() calls between two runs of the cycle collector (see ``executor_paper``).
    COLLECT_EVERY = 32

    def __init__(self, tmp_path, monkeypatch):
        self.tmp_path, self.monkeypatch = tmp_path, monkeypatch
        self.executors_built = 0

    def write(self, name: str, tail: str = '', base: str = BASE_YAML) -> str:
        path = self.tmp_path / name
        path.write_text(base + f'duckdb_path: {self.tmp_path / "mmr.duckdb"}\n'
                               f'history_duckdb_path: {self.tmp_path / "history.duckdb"}\n' + tail)
        return str(path)

    def env(self, **values) -> None:
        for name, value in values.items():
            if value is None:
                self.monkeypatch.delenv(name, raising=False)
            else:
                self.monkeypatch.setenv(name, value)

    @staticmethod
    def trader(container: Container) -> Trader:
        return container.resolve(Trader, simulation=False)

    @staticmethod
    def runtime(container: Container) -> StrategyRuntime:
        return container.resolve(StrategyRuntime)

    def executor_paper(self, runtime: StrategyRuntime) -> bool:
        """The paper flag of the REAL AutoExecutor the REAL ``connect()`` builds for THIS runtime,
        in the environment as it is at this moment. Built every time it is asked for.

        Until review one answer was kept per (paper flag, mode, port) of the runtime - "the only
        arguments that differ between two runtimes resolved from these files, whatever the
        environment says". That is true of the code as it stands and of no other: ``connect()``
        ran for 18 cells of the lattice and the other 954 that resolve were handed the flag of an
        EARLIER cell, always one with IB_ACCOUNT unset. An executor that believes paper whenever
        compose's empty IB_ACCOUNT is in the environment, one that does so when IB_ACCOUNT names a
        D id, and one that never does when it names a U id each passed every test of this file.

        ``connect()`` leaves the runtime holding an open journal (a SQLite connection), and a
        runtime and its executor refer to each other, so only the cycle collector frees them.
        The lattice builds 972: collect as we go, so that no more than a few dozen journals are
        ever open at once (a default macOS shell allows a process 256 files).
        """
        runtime.connect()
        assert isinstance(runtime.auto_executor, AutoExecutor)
        flag = runtime.auto_executor.paper_trading
        runtime.auto_executor.stop()        # never started: nothing was submitted to it
        self.executors_built += 1
        if self.executors_built % self.COLLECT_EVERY == 0:
            gc.collect()
        return flag

    @contextlib.contextmanager
    def trading_database_held_open(self):
        """One handle on the trading database, open for the length of the block.

        Speed only; nothing ``connect()`` does is replaced. It opens that file four times
        through short-lived connections, and DuckDB builds a whole database instance for each
        one (9 ms) unless this process already has the file open (0.5 ms): over a lattice, the
        difference between five seconds and forty. The path is spelt the way DuckDBConnection
        spells it (realpath) - another spelling would be another instance, and its lock.
        """
        handle = duckdb.connect(os.path.realpath(self.tmp_path / 'mmr.duckdb'))
        try:
            yield
        finally:
            handle.close()


@pytest.fixture
def stack(tmp_path, monkeypatch):
    for name in CONFIGURATION_ENVIRONMENT:
        monkeypatch.delenv(name, raising=False)
    # connect() constructs these three endpoint classes; none is bound or connected by it, and
    # a test must not leave ZMQ contexts behind. Everything else in connect() is real.
    for name in ('RPCClient', 'RPCServer', 'MessageBusClient'):
        monkeypatch.setattr(runtime_module, name, Endpoint)
    monkeypatch.setattr(runtime_module.bus, 'StrategyServiceApi', Endpoint)
    return Stack(tmp_path, monkeypatch)


def written_back(container: Container) -> tuple:
    """(mode, account, port, paper flag) as the dict ``Container.resolve`` reads holds them."""
    config = container.config()
    return (config['trading_mode'], config['ib_account'], config['ib_server_port'], config['paper_trading'])


def typed(container: Container) -> tuple:
    config = container.typed_config()
    return (config.trading_mode, config.ib.account, config.ib.server_port, config.paper_trading)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 1. TRADING_MODE in the environment - the input production uses
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestTheEnvironmentsModeDecides:
    """docker-compose.yml, scripts/docker-entrypoint.sh and start_services.sh all hand the services
    their mode as TRADING_MODE in the environment. It beats the YAML key."""

    def test_live_in_the_environment_beats_paper_in_the_yaml(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(TRADING_MODE='live')
        config = MMRConfig.from_yaml(path)
        assert (config.trading_mode, config.ib.account, config.ib.server_port, config.paper_trading) == \
            ('live', LIVE_ACCOUNT, LIVE_PORT, False)

    def test_paper_in_the_environment_beats_live_in_the_yaml(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: live\n')
        stack.env(TRADING_MODE='paper')
        config = MMRConfig.from_yaml(path)
        assert (config.trading_mode, config.ib.account, config.ib.server_port, config.paper_trading) == \
            ('paper', PAPER_ACCOUNT, PAPER_PORT, True)

    def test_the_trader_and_the_runtime_are_built_for_the_environments_mode(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(TRADING_MODE='live')
        container = Container(path)
        trader, runtime = stack.trader(container), stack.runtime(container)
        assert (trader.ib_account, trader.ib_server_port, trader.paper_trading) == (LIVE_ACCOUNT, LIVE_PORT, False)
        assert (runtime.paper_trading, runtime.trading_mode) == (False, 'live')
        assert stack.executor_paper(runtime) is False

    @pytest.mark.parametrize('spelling', ['Live', ' live', 'LIVE\t', 'live\n'])
    def test_the_environments_mode_is_trimmed_and_lowered_like_the_yamls(self, stack, spelling):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(TRADING_MODE=spelling)
        assert written_back(Container(path)) == ('live', LIVE_ACCOUNT, LIVE_PORT, False)

    @pytest.mark.parametrize('mode, gateway_port, account, paper', [
        ('live', '4003', LIVE_ACCOUNT, False),
        ('paper', '4004', PAPER_ACCOUNT, True),
    ])
    def test_in_the_environment_a_container_has_every_object_is_built_for_that_mode(
            self, stack, mode, gateway_port, account, paper):
        """The whole environment compose and the entrypoint hand a service, not TRADING_MODE
        alone: the mode, the gateway port derived from it, and IB_ACCOUNT forwarded EMPTY
        (``${IB_ACCOUNT:-}``, a .env that names no account) - over a file that says the other
        mode. The trader is on that mode's account and passes its pin; the runtime and the
        executor ``connect()`` builds in THIS environment believe the same thing.

        An executor that believed paper whenever IB_ACCOUNT is empty sat beside a live trader
        here, and no test of this file noticed: its flag was read from an earlier runtime."""
        other = 'paper' if mode == 'live' else 'live'
        path = stack.write('trader.yaml', f'trading_mode: {other}\n')
        stack.env(TRADING_MODE=mode, IB_SERVER_PORT=gateway_port, IB_ACCOUNT='')
        container = Container(path)
        trader, runtime = stack.trader(container), stack.runtime(container)
        assert (trader.ib_account, trader.ib_server_port, trader.paper_trading) == (account, int(gateway_port), paper)
        assert trader._assert_account_pinned([account]) == account
        assert (runtime.paper_trading, runtime.trading_mode) == (paper, mode)
        assert stack.executor_paper(runtime) is paper

    @pytest.mark.parametrize('mode, gateway_port, pinned, paper', [
        ('live', '4003', 'U12345678', False),
        ('live', '4003', 'U7654321', False),
        ('paper', '4004', 'DU1234567', True),
    ], ids=['live, a live id of eight digits', 'live, a live id of seven digits', 'paper, a paper id'])
    def test_in_the_environment_of_a_container_whose_env_file_pins_its_account_every_object_is_built_for_that_mode(
            self, stack, mode, gateway_port, pinned, paper):
        """The same environment with IB_ACCOUNT naming an account, as a .env that pins one
        gives it - an id of the length IBKR issues, which is neither of the file's and none of
        the ids the lattice has - over a file that says the other mode. The trader is on the
        PINNED account, passes its pin against a login that manages it, and refuses one that
        manages only the file's two; the runtime and the executor ``connect()`` builds in this
        environment believe what the mode says.

        An executor that believed paper when IB_ACCOUNT holds an issued id sat beside a live
        trader on U12345678 here - real money, no live arm asked for - and passed every test
        of this file and of the spec: no test built an executor with such an id in the
        environment."""
        other = 'paper' if mode == 'live' else 'live'
        path = stack.write('trader.yaml', f'trading_mode: {other}\n')
        stack.env(TRADING_MODE=mode, IB_SERVER_PORT=gateway_port, IB_ACCOUNT=pinned)
        container = Container(path)
        assert written_back(container) == (mode, pinned, int(gateway_port), paper)
        trader, runtime = stack.trader(container), stack.runtime(container)
        assert (trader.ib_account, trader.ib_server_port, trader.paper_trading) == (pinned, int(gateway_port), paper)
        assert trader._assert_account_pinned(['DU7777777', pinned]) == pinned         # a login with two accounts
        with pytest.raises(AccountNotPinnedError, match='is not among IB managed accounts'):
            trader._assert_account_pinned([PAPER_ACCOUNT, LIVE_ACCOUNT])
        assert (runtime.paper_trading, runtime.trading_mode) == (paper, mode)
        assert stack.executor_paper(runtime) is paper


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 2. Which file is read: TRADER_CONFIG against an explicit path
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestWhichFileIsRead:
    """``TRADER_CONFIG`` overrides the config file path (documented), including a path handed
    to the Container explicitly - which is what ``--config`` becomes. Pinned by name: it is
    today's rule, and one of the three readers of BUG-89."""

    def _two_files(self, stack):
        named_by_environment = stack.write(
            'environment.yaml', 'trading_mode: paper\n',
            base=BASE_YAML.replace(PAPER_ACCOUNT, 'DU_ENVIRONMENT_FILE'))
        named_by_argument = stack.write(
            'argument.yaml', 'trading_mode: live\n',
            base=BASE_YAML.replace(LIVE_ACCOUNT, 'U_ARGUMENT_FILE'))
        return named_by_environment, named_by_argument

    def test_trader_config_beats_an_explicit_path(self, stack):
        named_by_environment, named_by_argument = self._two_files(stack)
        stack.env(TRADER_CONFIG=named_by_environment)
        container = Container(named_by_argument)
        assert container.config_file == named_by_environment
        assert written_back(container) == ('paper', 'DU_ENVIRONMENT_FILE', PAPER_PORT, True)
        assert stack.trader(container).ib_account == 'DU_ENVIRONMENT_FILE'

    def test_without_trader_config_the_explicit_path_is_read(self, stack):
        _, named_by_argument = self._two_files(stack)
        container = Container(named_by_argument)
        assert container.config_file == named_by_argument
        assert written_back(container) == ('live', 'U_ARGUMENT_FILE', LIVE_PORT, False)

    def test_an_empty_trader_config_is_not_a_path(self, stack):
        _, named_by_argument = self._two_files(stack)
        stack.env(TRADER_CONFIG='')
        assert Container(named_by_argument).config_file == named_by_argument

    def test_a_blank_trader_config_is_a_path_that_names_no_file_and_refuses(self, stack):
        """Unlike the empty one: a variable holding only whitespace is not read as unset, so
        the path handed to the Container is not quietly read instead."""
        _, named_by_argument = self._two_files(stack)
        stack.env(TRADER_CONFIG=' ')
        with pytest.raises(ValueError, match='TRADER_CONFIG set incorrectly'):
            Container(named_by_argument)

    def test_a_trader_config_that_names_no_file_refuses(self, stack):
        _, named_by_argument = self._two_files(stack)
        stack.env(TRADER_CONFIG=str(stack.tmp_path / 'missing.yaml'))
        with pytest.raises(ValueError, match='TRADER_CONFIG set incorrectly'):
            Container(named_by_argument)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 3. The write-back: what Container.resolve hands the constructors
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestTheWriteBack:
    """``Container.resolve`` reads a plain dict. The resolved account, port, paper flag and
    normalised mode reach a constructor only because ``Container.__init__`` writes them back
    into it. Each of the four is asserted in BOTH modes, on the dict and on the object built."""

    @pytest.mark.parametrize('tail, expected', [
        ('trading_mode: paper\n', ('paper', PAPER_ACCOUNT, PAPER_PORT, True)),
        ('trading_mode: live\n', ('live', LIVE_ACCOUNT, LIVE_PORT, False)),
        # the mode written back is the NORMALISED one, not the operator's spelling
        ('trading_mode: "  Paper "\n', ('paper', PAPER_ACCOUNT, PAPER_PORT, True)),
        ('trading_mode: LIVE\n', ('live', LIVE_ACCOUNT, LIVE_PORT, False)),
    ])
    def test_the_dict_holds_the_resolved_identity_and_agrees_with_the_typed_config(self, stack, tail, expected):
        container = Container(stack.write('trader.yaml', tail))
        assert written_back(container) == expected
        assert typed(container) == expected

    def test_a_yaml_paper_trading_or_ib_account_key_is_overwritten_not_believed(self, stack):
        """The YAML cannot state the paper flag or the active account beside the mode."""
        container = Container(stack.write(
            'trader.yaml', 'trading_mode: live\npaper_trading: true\nib_account: DU_STATED\nib_server_port: 5555\n'))
        assert written_back(container) == ('live', LIVE_ACCOUNT, LIVE_PORT, False)
        trader = stack.trader(container)
        assert (trader.ib_account, trader.ib_server_port, trader.paper_trading) == (LIVE_ACCOUNT, LIVE_PORT, False)

    @pytest.mark.parametrize('tail, account, port, paper', [
        ('trading_mode: paper\n', PAPER_ACCOUNT, PAPER_PORT, True),
        ('trading_mode: live\n', LIVE_ACCOUNT, LIVE_PORT, False),
    ])
    def test_the_trader_is_built_with_the_modes_account_port_and_paper_flag(self, stack, tail, account, port, paper):
        trader = stack.trader(Container(stack.write('trader.yaml', tail)))
        assert (trader.ib_account, trader.ib_server_port) == (account, port)
        assert trader.paper_trading is paper

    @pytest.mark.parametrize('tail, paper, mode', [
        ('trading_mode: paper\n', True, 'paper'),
        ('trading_mode: live\n', False, 'live'),
        ('trading_mode: Paper\n', True, 'paper'),
    ])
    def test_the_runtime_and_its_executor_are_built_with_the_modes_paper_flag(self, stack, tail, paper, mode):
        runtime = stack.runtime(Container(stack.write('trader.yaml', tail)))
        assert runtime.paper_trading is paper           # gates the load of paper_only strategies
        assert runtime.trading_mode == mode             # decides AutoExecutor(paper_trading=...)
        assert runtime.ib_server_port == (PAPER_PORT if paper else LIVE_PORT)
        assert stack.executor_paper(runtime) is paper

    def test_in_live_mode_the_real_pin_accepts_the_live_account_and_refuses_the_paper_one(self, stack):
        trader = stack.trader(Container(stack.write('trader.yaml', 'trading_mode: live\n')))
        assert trader._assert_account_pinned([LIVE_ACCOUNT]) == LIVE_ACCOUNT
        with pytest.raises(AccountNotPinnedError):
            trader._assert_account_pinned([PAPER_ACCOUNT])

    def test_in_paper_mode_the_real_pin_accepts_the_paper_account_and_refuses_the_live_one(self, stack):
        trader = stack.trader(Container(stack.write('trader.yaml', 'trading_mode: paper\n')))
        assert trader._assert_account_pinned([PAPER_ACCOUNT]) == PAPER_ACCOUNT
        with pytest.raises(AccountNotPinnedError):
            trader._assert_account_pinned([LIVE_ACCOUNT])


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 4. An EMPTY variable: a value in from_yaml, unset in Container.resolve
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestAnEmptyVariable:
    """The two layers disagree about ``VAR=''`` and both halves are load-bearing: compose
    forwards ``IB_ACCOUNT: ${IB_ACCOUNT:-}``, i.e. an EMPTY variable, into every container
    whose .env does not name an account."""

    def test_from_yaml_an_empty_trading_mode_refuses_even_when_the_yaml_names_a_mode(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(TRADING_MODE='')
        with pytest.raises(ValueError, match="trading_mode must be 'paper' or 'live', got ''"):
            MMRConfig.from_yaml(path)

    def test_from_yaml_an_empty_per_mode_account_blanks_the_yamls(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(IB_PAPER_ACCOUNT='')
        config = MMRConfig.from_yaml(path)
        assert config.ib.paper_account == '' and config.ib.account == ''
        # ... which the real pin then refuses: the service does not start on a blank account
        trader = stack.trader(Container(path))
        assert trader.ib_account == ''
        with pytest.raises(AccountNotPinnedError, match='no ib_account configured'):
            trader._assert_account_pinned([PAPER_ACCOUNT])

    def test_from_yaml_an_empty_port_variable_refuses_to_start(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(IB_SERVER_PORT='')
        with pytest.raises(ValueError, match='invalid literal for int'):
            MMRConfig.from_yaml(path)

    def test_an_empty_ib_account_is_no_account_in_either_layer(self, stack):
        """The one variable both layers read as unset when empty - compose's default."""
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(IB_ACCOUNT='')
        container = Container(path)
        assert written_back(container) == ('paper', PAPER_ACCOUNT, PAPER_PORT, True)
        assert stack.trader(container).ib_account == PAPER_ACCOUNT

    def test_container_resolve_an_empty_variable_cannot_blank_a_yaml_value(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(IB_ACCOUNT='', PAPER_TRADING='', IB_SERVER_ADDRESS='', UNIVERSE_LIBRARY='')
        # from_yaml takes the last two as values (the typed config is blanked) ...
        assert MMRConfig.from_yaml(path).ib.server_address == ''
        # ... the constructor parameters are filled from the YAML all the same
        trader = stack.trader(Container(path))
        assert trader.ib_account == PAPER_ACCOUNT
        assert trader.paper_trading is True                 # not a refusal to parse '' as a bool
        assert trader.ib_server_address == '127.0.0.1'
        assert trader.universe_library == 'Universes'

    # Only the EMPTY string is "unset". A variable that holds nothing but whitespace is a
    # value, in both layers - the boundary one step past compose's `${VAR:-}` default.

    def test_from_yaml_a_blank_variable_is_a_value_as_the_empty_one_is(self, stack):
        """The typed config's own fields, filled by the loop in from_yaml: the blank
        variable is taken, not skipped in favour of the YAML's value."""
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(IB_PAPER_ACCOUNT=' ', IB_SERVER_ADDRESS='\t', UNIVERSE_LIBRARY=' ')
        config = MMRConfig.from_yaml(path)
        assert (config.ib.paper_account, config.ib.account) == (' ', ' ')
        assert (config.ib.server_address, config.storage.universe_library) == ('\t', ' ')
        assert config.ib.live_account == LIVE_ACCOUNT           # a key no variable names is still the YAML's
        # (a blank TRADING_MODE, and a blank port, refuse: the last rows of EDGES, section 8)

    @pytest.mark.parametrize('variable, kind', [
        ('PAPER_TRADING', 'bool'), ('REQUIRE_PROPOSAL_APPROVAL', 'bool'),
        ('APPROVER_REQUIRED_ABOVE_USD', 'float'), ('PROPOSAL_TTL_HOURS', 'float'),
    ])
    @pytest.mark.parametrize('blank', [' ', '\t'], ids=['a space', 'a tab'])
    @pytest.mark.parametrize('mode', ['paper', 'live'])
    def test_container_resolve_a_blank_flag_or_amount_variable_refuses_the_constructor(
            self, stack, variable, kind, blank, mode):
        """It is not read as unset (the YAML's value, or the mode's flag, would then be in
        force as if the variable had never been exported): it is a value that is neither a
        flag nor a number, and the Trader is not built. In either mode - live is the one in
        which the gate, the threshold and the time-to-live guard real money."""
        path = stack.write('trader.yaml', f'trading_mode: {mode}\nrequire_proposal_approval: false\n'
                                          'approver_required_above_usd: 0\nproposal_ttl_hours: 24\n')
        stack.env(**{variable: blank})
        container = Container(path)                                      # a CLI process still loads
        with pytest.raises(ContainerResolutionError) as refusal:
            stack.trader(container)
        assert str(refusal.value).startswith(f'env var {variable}={blank!r} cannot be coerced to {kind}: ')

    def test_container_resolve_a_blank_text_variable_is_the_value_not_the_yamls(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(IB_SERVER_ADDRESS=' ', UNIVERSE_LIBRARY='\t')
        trader = stack.trader(Container(path))
        assert (trader.ib_server_address, trader.universe_library) == (' ', '\t')

    def test_a_blank_ib_account_is_an_account_in_both_layers_and_the_real_pin_refuses_it(self, stack):
        """Unlike the empty one. from_yaml takes it as THE account, the Container hands it to
        the Trader as written, and the trader does not start: the mode's own account is not
        quietly used instead."""
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(IB_ACCOUNT=' ')
        assert MMRConfig.from_yaml(path).ib.account == ' '
        container = Container(path)
        assert written_back(container) == ('paper', ' ', PAPER_PORT, True)
        trader = stack.trader(container)
        assert trader.ib_account == ' '
        with pytest.raises(AccountNotPinnedError, match='is not among IB managed accounts'):
            trader._assert_account_pinned([PAPER_ACCOUNT])


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 5. Environment over YAML for a key present in BOTH
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestEnvironmentOverYamlForAKeyPresentInBoth:
    """The existing 'env overrides' examples use a YAML WITHOUT the key, which a rule of 'the
    YAML wins when it has the key' also passes. Here both name a value and they differ."""

    def test_from_yaml_identity_keys(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(IB_PAPER_ACCOUNT='DU_FROM_ENV', IB_PAPER_PORT='4004',
                  IB_LIVE_ACCOUNT='U_FROM_ENV', IB_LIVE_PORT='4003')
        config = MMRConfig.from_yaml(path)
        assert (config.ib.paper_account, config.ib.paper_port) == ('DU_FROM_ENV', 4004)
        assert (config.ib.live_account, config.ib.live_port) == ('U_FROM_ENV', 4003)
        assert (config.ib.account, config.ib.server_port) == ('DU_FROM_ENV', 4004)
        stack.env(TRADING_MODE='live')
        config = MMRConfig.from_yaml(path)
        assert (config.ib.account, config.ib.server_port) == ('U_FROM_ENV', 4003)

    def test_from_yaml_a_key_that_is_not_about_identity(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(IB_SERVER_ADDRESS='10.9.8.7', ZMQ_RPC_SERVER_PORT='4242')
        config = MMRConfig.from_yaml(path)
        assert config.ib.server_address == '10.9.8.7'
        assert config.zmq.rpc_server_port == 4242

    def test_container_resolve(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(IB_SERVER_ADDRESS='10.9.8.7', TRADING_RUNTIME_IB_CLIENT_ID='77')
        trader = stack.trader(Container(path))
        assert (trader.ib_server_address, trader.trading_runtime_ib_client_id) == ('10.9.8.7', 77)

    def test_ib_account_and_ib_server_port_override_what_the_mode_chose(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(IB_ACCOUNT='DU222', IB_SERVER_PORT='4004')
        container = Container(path)
        assert written_back(container) == ('paper', 'DU222', 4004, True)
        trader = stack.trader(container)
        assert (trader.ib_account, trader.ib_server_port) == ('DU222', 4004)
        assert stack.runtime(container).ib_server_port == 4004


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 6. PAPER_TRADING and the raw TRADING_MODE: what reaches a constructor past the write-back
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestWhatReachesAConstructorPastTheWriteBack:
    """``Container.resolve`` lets the environment variable of a constructor parameter beat
    the dict - except the paper flag, which is the Container's own (owner decision 14a): the
    Trader and the runtime hold the flag of the resolved mode whatever PAPER_TRADING says. The
    raw TRADING_MODE still reaches the runtime as typed. What the executor then asks the
    trader before an open is in tests/test_executor_trading_identity.py."""

    @pytest.mark.parametrize('mode, stated', [('paper', 'false'), ('paper', '0'), ('live', 'true'), ('live', 'on')])
    def test_paper_trading_no_longer_overrides_the_flag_of_the_trader_or_of_the_runtime(
            self, stack, mode, stated, caplog):
        """Until decision 14a PAPER_TRADING replaced both flags and nothing else (this test
        asserted it): a trader told PAPER_TRADING=false over a paper mode believed live and
        passed its pin on a live account beside an executor built for paper (BUG-86). Both
        hold the mode's flag now, and the variable that disagrees is said at ERROR."""
        paper = mode == 'paper'
        path = stack.write('trader.yaml', f'trading_mode: {mode}\n')
        stack.env(PAPER_TRADING=stated)
        container = Container(path)
        assert written_back(container)[0] == mode and written_back(container)[3] is paper
        with caplog.at_level('ERROR'):
            trader = stack.trader(container)
            again = stack.trader(container)
        assert trader.paper_trading is paper and again.paper_trading is paper
        runtime = stack.runtime(container)
        assert runtime.paper_trading is paper
        assert runtime.trading_mode == mode and stack.executor_paper(runtime) is paper
        said = [record.getMessage() for record in caplog.records if 'PAPER_TRADING' in record.getMessage()]
        assert said == [f'PAPER_TRADING={stated} is no longer read: the mode is {mode} (trading_mode / TRADING_MODE)'], (
            'said once by the Container that sees it, however many constructors it resolves')

    @pytest.mark.parametrize('mode, stated', [('paper', 'true'), ('paper', ' TRUE '), ('live', 'false'), ('live', 'no')])
    def test_a_paper_trading_that_agrees_with_the_mode_is_not_said(self, stack, mode, stated, caplog):
        path = stack.write('trader.yaml', f'trading_mode: {mode}\n')
        stack.env(PAPER_TRADING=stated)
        with caplog.at_level('ERROR'):
            assert stack.trader(Container(path)).paper_trading is (mode == 'paper')
        assert not [record for record in caplog.records if 'PAPER_TRADING' in record.getMessage()]

    def test_the_trader_of_a_paper_mode_told_paper_trading_false_refuses_a_live_account_at_its_pin(self, stack):
        """BUG-86's one-environment case: mode paper, PAPER_TRADING=false and a live
        IB_ACCOUNT. The trader believed live and its pin PASSED on the live account."""
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(PAPER_TRADING='false', IB_ACCOUNT='U888')
        trader = stack.trader(Container(path))
        assert (trader.ib_account, trader.paper_trading) == ('U888', True)
        with pytest.raises(AccountNotPinnedError, match='trading_mode is "paper" but ib_account "U888" looks live'):
            trader._assert_account_pinned(['U888'])

    @pytest.mark.parametrize('mode, stated, account', [('live', 'true', LIVE_ACCOUNT), ('paper', 'false', PAPER_ACCOUNT)])
    def test_a_trader_starts_in_the_mode_that_was_stated_on_that_modes_account(self, stack, mode, stated, account):
        """What decision 14a newly permits: these two refused at the pin while PAPER_TRADING
        replaced the flag ("trading_mode is paper but ib_account looks live", and the
        reverse). The variable is not read: the trader starts on the mode's own account."""
        path = stack.write('trader.yaml', f'trading_mode: {mode}\n')
        stack.env(PAPER_TRADING=stated)
        trader = stack.trader(Container(path))
        assert trader._assert_account_pinned([account]) == account

    def test_a_malformed_paper_trading_refuses_the_constructor_not_the_container(self, stack):
        path = stack.write('trader.yaml', 'trading_mode: paper\n')
        stack.env(PAPER_TRADING='flase')
        container = Container(path)                                      # a CLI process still loads
        with pytest.raises(ContainerResolutionError, match='PAPER_TRADING'):
            stack.trader(container)
        with pytest.raises(ContainerResolutionError, match='PAPER_TRADING'):
            stack.runtime(container)

    def test_the_runtime_is_given_the_environments_mode_as_typed_the_trader_the_normalised_one(self, stack):
        """The fail-closed direction (register G34): 'Paper' is paper for the trader and NOT
        paper for the executor, which then asks for the live arm."""
        path = stack.write('trader.yaml', 'trading_mode: live\n')
        stack.env(TRADING_MODE='Paper')
        container = Container(path)
        assert written_back(container) == ('paper', PAPER_ACCOUNT, PAPER_PORT, True)
        assert stack.trader(container).paper_trading is True
        runtime = stack.runtime(container)
        assert runtime.trading_mode == 'Paper' and runtime.paper_trading is True
        assert stack.executor_paper(runtime) is False

    @pytest.mark.parametrize('mode', ['paper', 'live'])
    @pytest.mark.parametrize('ib_account', [None, '', 'DU222', 'U888', ' ', ' DU222 ', 'du222', 'U888\n',
                                            # ids of the length IBKR issues: none of the eight above is one
                                            'DU1234567', 'U1234567', 'U12345678', 'DF1234567', ' DU1234567 ', 'du1234567',
                                            # and text that is no id at all
                                            'paper', 'none', 'Ünïcödé-1234567'],
                             ids=['unset', 'empty', 'a D id', 'a U id', 'blank', 'a padded D id', 'a lower-case d id',
                                  'a U id and a newline',
                                  'a paper id as IBKR issues one', 'a live id of seven digits', 'a live id of eight digits',
                                  "an advisor's paper id", 'a padded issued paper id', 'an issued paper id in lower case',
                                  'the word paper', 'the word none', 'text outside ASCII with seven digits in it'])
    def test_ib_account_whatever_it_holds_reaches_the_trader_and_never_the_executor(self, stack, mode, ib_account):
        """IB_ACCOUNT replaces the Trader's account (a non-empty one, as written) and is nothing
        to the executor: that is built from the mode, in the environment the variable is in.

        So in live mode no IB_ACCOUNT - not the empty one compose forwards, not a paper id,
        padded or lower-case - makes an executor believe paper. In paper mode a live id does
        not stop it believing paper (the trader's pin refuses that account, and before an open
        the executor asks the trader: tests/test_executor_trading_identity.py).

        Until review every id here had at most five characters, and an executor that believes
        paper when IB_ACCOUNT holds an id of the shape IBKR issues (`DU` and seven digits, `U`
        and seven or eight) passed this file: six such ids are for it, and three texts that
        are no id at all follow them.
        """
        path = stack.write('trader.yaml', f'trading_mode: {mode}\n')
        stack.env(IB_ACCOUNT=ib_account)
        container = Container(path)
        assert stack.trader(container).ib_account == (ib_account or {'paper': PAPER_ACCOUNT, 'live': LIVE_ACCOUNT}[mode])
        runtime = stack.runtime(container)
        assert runtime.trading_mode == mode
        assert stack.executor_paper(runtime) is (mode == 'paper')


class TestTheExecutorIsBuiltEveryTimeItIsAskedFor:
    """What every ``executor paper=`` in this file rests on, driven by hand: ``Stack.executor_paper``
    answers for the runtime it is GIVEN, in the environment as it is NOW - never with a flag it
    remembers from a runtime that looked the same."""

    def test_two_runtimes_alike_in_every_argument_each_get_the_executor_of_their_own_environment(self, stack, monkeypatch):
        """An executor is planted that believes paper exactly when IB_ACCOUNT is EMPTY - one
        of the three that passed this file while the flag was kept per (paper flag, mode, port).
        Two runtimes are resolved from one live file, the first with IB_ACCOUNT unset and the
        second with it empty: alike in all three, and in everything else a runtime holds. Each
        must be answered with what was built for it."""
        class BelievesPaperWhenIbAccountIsEmpty(AutoExecutor):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.paper_trading = os.environ.get('IB_ACCOUNT') == ''

        monkeypatch.setattr(runtime_module, 'AutoExecutor', BelievesPaperWhenIbAccountIsEmpty)
        path = stack.write('trader.yaml', 'trading_mode: live\n')
        first = stack.runtime(Container(path))
        stack.env(IB_ACCOUNT='')
        second = stack.runtime(Container(path))
        assert (first.paper_trading, first.trading_mode, first.ib_server_port) == \
            (second.paper_trading, second.trading_mode, second.ib_server_port) == (False, 'live', LIVE_PORT)

        stack.env(IB_ACCOUNT=None)
        assert stack.executor_paper(first) is False
        stack.env(IB_ACCOUNT='')
        assert stack.executor_paper(second) is True             # its own, not the first one's
        stack.env(IB_ACCOUNT='U888')
        assert stack.executor_paper(stack.runtime(Container(path))) is False
        assert stack.executors_built == 3

    def test_the_real_executor_is_what_is_built_when_nothing_is_planted(self, stack):
        """The control for the test above: the same two runtimes with the real class."""
        path = stack.write('trader.yaml', 'trading_mode: live\n')
        first = stack.runtime(Container(path))
        stack.env(IB_ACCOUNT='')
        second = stack.runtime(Container(path))
        assert stack.executor_paper(first) is False and stack.executor_paper(second) is False
        assert type(first.auto_executor) is AutoExecutor and type(second.auto_executor) is AutoExecutor
        assert first.auto_executor is not second.auto_executor


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 7. The lattice against the answers recorded at bb94882
# ═════════════════════════════════════════════════════════════════════════════════════════════

def answer_through_the_real_stack(stack: Stack, path: str) -> str:
    """One cell's answer, as text: what the Container resolved and what each consumer was
    built with. The environment is the caller's."""
    try:
        container = Container(path)
    except ValueError as refusal:
        return f'REFUSED {type(refusal).__name__}: {refusal}'
    mode, account, port, paper = written_back(container)
    assert typed(container) == (mode, account, port, paper), 'the dict and the typed config disagree'
    trader, runtime = stack.trader(container), stack.runtime(container)
    try:
        trader._assert_account_pinned([trader.ib_account])      # a gateway that manages exactly this account
        pin = 'ok'
    except AccountNotPinnedError:
        pin = 'refused'
    return (f'identity mode={mode} account={account} port={port} paper={paper}'
            f' | trader account={trader.ib_account} port={trader.ib_server_port} paper={trader.paper_trading} pin={pin}'
            f' | runtime paper={runtime.paper_trading} mode={runtime.trading_mode!r}'
            f' | executor paper={stack.executor_paper(runtime)}')


def lattice_through_the_real_stack(stack: Stack, also_in_the_file: str = '') -> dict:
    """Every cell's answer, each resolved by itself: its own Container, Trader and runtime, and
    its own ``connect()`` - so its own executor - under its own environment."""
    paths = {label: stack.write(f'lattice_{index}.yaml', tail + also_in_the_file)
             for index, (label, tail) in enumerate(YAML_MODE.items())}
    answers = {}
    built_before = stack.executors_built
    with stack.trading_database_held_open():
        for labels, yaml_label, env in lattice_cells():
            stack.env(**env)
            answers[labels] = answer_through_the_real_stack(stack, paths[yaml_label])
    # connect() ran once for every cell that resolved, and for no other: 972 executors, not 18.
    resolved = sum(not answer.startswith('REFUSED') for answer in answers.values())
    assert stack.executors_built - built_before == resolved == RESOLVING_CELLS
    return answers


def read_recorded() -> dict:
    rows = {}
    for line in RECORDED.read_text(encoding='utf-8').splitlines():
        if line and not line.startswith('#'):
            *labels, answer = line.split('\t')
            rows[tuple(labels)] = answer
    return rows


def render(answers: dict) -> str:
    head = ('# What each cell of the identity lattice resolves to, through the real MMRConfig.from_yaml,\n'
            '# Container, Trader and StrategyRuntime (tests/test_identity_precedence.py). The identity of\n'
            '# every cell is as recorded at commit bb94882, BEFORE trader/trading/service_identity.py was\n'
            '# extracted. Re-recorded with owner decision 14a (BUG-86): PAPER_TRADING no longer replaces\n'
            '# the paper flag of the Trader or of the runtime - 324 cells moved in `trader ... paper=`,\n'
            '# `pin=` and `runtime paper=`, none in `identity`. Re-recorded with owner decision 14b\n'
            '# (BUG-87): a mode that nothing names is paper - the 72 cells with no value for the YAML\n'
            '# key (absent, null) and TRADING_MODE unset moved from the live identity to the paper one\n'
            '# and are, word for word, the cells with `paper` in the file. Not a spec - see that file.\n'
            '# yaml trading_mode\tTRADING_MODE\tPAPER_TRADING\tIB_ACCOUNT\tIB_SERVER_PORT\tanswer\n')
    return head + ''.join('\t'.join(labels) + '\t' + answer + '\n' for labels, answer in answers.items())


class TestTheLatticeAgainstTheRecordedAnswers:
    def test_every_cell_resolves_today_as_it_did_before_the_extraction(self, stack):
        answers = lattice_through_the_real_stack(stack)
        dump = os.environ.get('MMR_DUMP_IDENTITY_LATTICE')
        if dump:
            Path(dump).write_text(render(answers), encoding='utf-8')
        recorded = read_recorded()
        assert list(answers) == list(recorded), 'the lattice and the recorded table have different cells'
        moved = [f'{labels}:\n      recorded {recorded[labels]}\n      today    {answers[labels]}'
                 for labels in answers if answers[labels] != recorded[labels]]
        assert not moved, f'{len(moved)} of {len(answers)} cells changed:\n' + '\n'.join(moved[:12])

    @pytest.mark.parametrize('never_the_answer', [
        pytest.param('ib_account: U_STATED\nib_server_port: 5555\n', id='an account and a port'),
        pytest.param('ib_account:\nib_server_port:\n', id='both keys with no value'),
    ])
    def test_a_yaml_ib_account_and_ib_server_port_in_every_file_move_no_cell(self, stack, never_the_answer):
        """The table was recorded from files that have neither key. With both in every file
        all 1,260 cells still resolve as recorded - identity, Trader, runtime, executor: a YAML
        ``ib_account`` / ``ib_server_port`` is never the answer, beside a non-empty IB_ACCOUNT
        (half the cells) or IB_SERVER_PORT (two thirds), beside the empty IB_ACCOUNT compose
        forwards, and with no variable at all."""
        answers = lattice_through_the_real_stack(stack, also_in_the_file=never_the_answer)
        recorded = read_recorded()
        assert list(answers) == list(recorded)
        moved = [f'{labels}:\n      recorded {recorded[labels]}\n      with it  {answers[labels]}'
                 for labels in answers if answers[labels] != recorded[labels]]
        assert not moved, f'{len(moved)} of {len(answers)} cells changed:\n' + '\n'.join(moved[:12])

    def test_the_recorded_table_is_the_whole_lattice_and_nothing_else(self):
        recorded = read_recorded()
        assert len(recorded) == 7 * 5 * 3 * 4 * 3 == 1260
        assert list(recorded) == [labels for labels, _, _ in lattice_cells()]

    def test_the_recorded_cells_in_which_nothing_names_a_mode_are_the_paper_cells(self):
        """Owner decision 14b, read off the table itself - so that a table dumped from a tree
        that still defaults to live (as this one's predecessor was, in these 72 cells) cannot
        be put in its place: where the file has no value for ``trading_mode`` and TRADING_MODE
        is unset, the whole answer - identity, Trader, pin, runtime, executor - is the one
        recorded for the same variables with ``trading_mode: paper`` in the file. Nowhere
        else does the table say paper without something naming it."""
        recorded = read_recorded()
        nothing_names_a_mode = [labels for labels in recorded if labels[0] in ('absent', 'null') and labels[1] == 'unset']
        assert len(nothing_names_a_mode) == 2 * 1 * 3 * 4 * 3 == 72
        for labels in nothing_names_a_mode:
            assert recorded[labels] == recorded[('paper',) + labels[1:]], labels
            assert recorded[labels].startswith('identity mode=paper '), labels
        # ... and an EMPTY TRADING_MODE over such a file is still a refusal, never the default
        for labels in recorded:
            if labels[0] in ('absent', 'null') and labels[1] == 'empty':
                assert recorded[labels] == ("REFUSED ValueError: trading_mode must be 'paper' or 'live', got '' — "
                                            "refusing to guess which account to trade"), labels

    def test_the_recorded_table_is_not_vacuous(self):
        """Every kind of answer is present, so a table of one repeated line cannot pass."""
        recorded = read_recorded()
        answers = set(recorded.values())
        assert sum(answer.startswith('REFUSED') for answer in recorded.values()) == 288
        assert len(answers) == 29      # 56 while PAPER_TRADING replaced the flag (until decision 14a)
        for fragment in ('mode=paper', 'mode=live', f'account={PAPER_ACCOUNT}', f'account={LIVE_ACCOUNT}',
                         'account=DU222', 'account=U888', f'port={PAPER_PORT}', f'port={LIVE_PORT}',
                         'port=4004', 'port=4003', 'pin=ok', 'pin=refused', "mode='Paper'",
                         'executor paper=True', 'executor paper=False'):
            assert any(fragment in answer for answer in answers), fragment


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 8. Edge inputs the lattice does not have, with the answers of bb94882 written out
# ═════════════════════════════════════════════════════════════════════════════════════════════

IDENTITY = 'identity'
EDGES = [
    # (yaml tail, environment, expected) - expected is (mode, account, port, paper) or an exception
    # the per-mode accounts and ports, from either source
    ('trading_mode: paper\n', {'IB_PAPER_ACCOUNT': 'DU_E', 'IB_LIVE_ACCOUNT': 'U_E'}, ('paper', 'DU_E', PAPER_PORT, True)),
    ('trading_mode: live\n', {'IB_PAPER_ACCOUNT': 'DU_E', 'IB_LIVE_ACCOUNT': 'U_E'}, ('live', 'U_E', LIVE_PORT, False)),
    ('trading_mode: paper\n', {'IB_PAPER_PORT': '14004', 'IB_LIVE_PORT': '14003'}, ('paper', PAPER_ACCOUNT, 14004, True)),
    ('trading_mode: live\n', {'IB_PAPER_PORT': '14004', 'IB_LIVE_PORT': '14003'}, ('live', LIVE_ACCOUNT, 14003, False)),
    ('trading_mode: live\n', {'IB_LIVE_ACCOUNT': ''}, ('live', '', LIVE_PORT, False)),
    # IB_ACCOUNT / IB_SERVER_PORT beat whatever the mode chose, from either source
    ('trading_mode: paper\n', {'IB_ACCOUNT': 'U888', 'IB_PAPER_ACCOUNT': 'DU_E'}, ('paper', 'U888', PAPER_PORT, True)),
    ('trading_mode: live\n', {'IB_SERVER_PORT': ' 4004 ', 'IB_LIVE_PORT': '14003'}, ('live', LIVE_ACCOUNT, 4004, False)),
    # a YAML `ib_account` / `ib_server_port` is never the answer ...
    ('trading_mode: paper\nib_account: U_STATED\nib_server_port: 5555\n', {}, ('paper', PAPER_ACCOUNT, PAPER_PORT, True)),
    # ... but a YAML `ib_server_port` that is not a number still refuses to start
    ('trading_mode: paper\nib_server_port: abc\n', {}, ValueError),
    ('trading_mode: paper\nib_server_port: abc\n', {'IB_SERVER_PORT': '4004'}, ('paper', PAPER_ACCOUNT, 4004, True)),
    # ports that are not whole numbers
    ('trading_mode: paper\n', {'IB_SERVER_PORT': 'abc'}, ValueError),
    ('trading_mode: paper\n', {'IB_PAPER_PORT': 'abc'}, ValueError),
    ('trading_mode: paper\n', {'IB_LIVE_PORT': ''}, ValueError),                 # the OTHER mode's port
    ('trading_mode: paper\nib_paper_port: 4004.9\n', {}, ('paper', PAPER_ACCOUNT, 4004, True)),
    ('trading_mode: paper\nib_paper_port: true\n', {}, ('paper', PAPER_ACCOUNT, 1, True)),
    ('trading_mode: paper\nib_paper_port: .inf\n', {}, OverflowError),
    ('trading_mode: paper\nib_paper_port: .nan\n', {}, ValueError),
    ('trading_mode: paper\nib_live_port: [4003]\n', {}, TypeError),
    # accounts that are not text
    ('trading_mode: paper\nib_paper_account: 12345\n', {}, ('paper', '12345', PAPER_PORT, True)),
    ('trading_mode: live\nib_live_account: true\n', {}, ('live', 'True', LIVE_PORT, False)),
    # a mode that is not text is read through str() and refused
    ('trading_mode: true\n', {}, ValueError),
    ('trading_mode: 5\n', {}, ValueError),
    ('trading_mode: [paper]\n', {}, ValueError),
    ('trading_mode: {paper: live}\n', {}, ValueError),
    ('trading_mode: ""\n', {}, ValueError),
    ('trading_mode: " "\n', {}, ValueError),
    ('trading_mode: paper live\n', {}, ValueError),
    # a junk port is reported before a junk mode (the order the keys are read in)
    ('trading_mode: papr\n', {'IB_SERVER_PORT': 'abc'}, ValueError),
    # an EMPTY IB_SERVER_PORT is not "no port": it refuses, in from_yaml and in the function alike
    ('trading_mode: paper\n', {'IB_SERVER_PORT': ''}, ValueError),
    ('trading_mode: paper\nib_server_port: 5555\n', {'IB_SERVER_PORT': ''}, ValueError),
    # An account that is NOT EMPTY but blank, or padded, is the account exactly as written:
    # nothing is trimmed, and a blank IB_ACCOUNT is not "no account" (only '' is) - the mode's
    # account is not used in its place. The trader's pin then refuses it (section 4).
    ('trading_mode: live\n', {'IB_ACCOUNT': ' '}, ('live', ' ', LIVE_PORT, False)),
    ('trading_mode: paper\n', {'IB_ACCOUNT': '\t'}, ('paper', '\t', PAPER_PORT, True)),
    ('trading_mode: paper\n', {'IB_ACCOUNT': ' U888 '}, ('paper', ' U888 ', PAPER_PORT, True)),
    ('trading_mode: paper\n', {'IB_ACCOUNT': 'DU222\n'}, ('paper', 'DU222\n', PAPER_PORT, True)),
    ('trading_mode: paper\nib_paper_account: " DU111 "\n', {}, ('paper', ' DU111 ', PAPER_PORT, True)),
    ('trading_mode: live\nib_live_account: "U999\\n"\n', {}, ('live', 'U999\n', LIVE_PORT, False)),
    ('trading_mode: live\nib_live_account: " "\n', {}, ('live', ' ', LIVE_PORT, False)),
    ('trading_mode: paper\n', {'IB_PAPER_ACCOUNT': ' DU_E '}, ('paper', ' DU_E ', PAPER_PORT, True)),
    ('trading_mode: live\n', {'IB_LIVE_ACCOUNT': '\tU_E'}, ('live', '\tU_E', LIVE_PORT, False)),
    ('trading_mode: paper\n', {'IB_PAPER_ACCOUNT': ' '}, ('paper', ' ', PAPER_PORT, True)),
    # ... and so is every other blank variable a value: a blank TRADING_MODE is not a mode and
    # a blank port is not a whole number. Both refuse; neither falls back to the file's.
    ('trading_mode: paper\n', {'TRADING_MODE': ' '}, ValueError),
    ('trading_mode: live\n', {'TRADING_MODE': '\t'}, ValueError),
    ('trading_mode: paper\n', {'IB_SERVER_PORT': ' '}, ValueError),
    ('trading_mode: paper\n', {'IB_PAPER_PORT': ' '}, ValueError),
    ('trading_mode: paper\n', {'IB_LIVE_PORT': '\t'}, ValueError),               # the OTHER mode's port
    # A mode that YAML reads as something falsy - `false`, `off`, `0` - is still a STATED mode:
    # it refuses like any other word. It is not "nothing names a mode" (which is paper: decision
    # 14b; it was live, BUG-87).
    ('trading_mode: false\n', {}, ValueError),
    ('trading_mode: off\n', {}, ValueError),
    ('trading_mode: 0\n', {}, ValueError),
    # a port VARIABLE with a fraction refuses (the same number in the file is cut to 4004: row 13)
    ('trading_mode: paper\n', {'IB_SERVER_PORT': '4004.0'}, ValueError),
    ('trading_mode: paper\n', {'IB_PAPER_PORT': '4004.9'}, ValueError),
    # an account that YAML reads as something falsy is text like any other, not "no account"
    ('trading_mode: paper\nib_paper_account: false\n', {}, ('paper', 'False', PAPER_PORT, True)),
    ('trading_mode: live\nib_live_account: 0\n', {}, ('live', '0', LIVE_PORT, False)),
]
EDGE_MESSAGES = {
    8: "invalid literal for int() with base 10: 'abc'",
    10: "invalid literal for int() with base 10: 'abc'",
    11: "invalid literal for int() with base 10: 'abc'",
    12: "invalid literal for int() with base 10: ''",
    15: 'cannot convert float infinity to integer',
    16: 'cannot convert float NaN to integer',
    17: "int() argument must be a string, a bytes-like object or a real number, not 'list'",
    20: "trading_mode must be 'paper' or 'live', got 'True' — refusing to guess which account to trade",
    21: "trading_mode must be 'paper' or 'live', got '5' — refusing to guess which account to trade",
    22: "trading_mode must be 'paper' or 'live', got \"['paper']\" — refusing to guess which account to trade",
    23: "trading_mode must be 'paper' or 'live', got \"{'paper': 'live'}\" — refusing to guess which account to trade",
    24: "trading_mode must be 'paper' or 'live', got '' — refusing to guess which account to trade",
    25: "trading_mode must be 'paper' or 'live', got ' ' — refusing to guess which account to trade",
    26: "trading_mode must be 'paper' or 'live', got 'paper live' — refusing to guess which account to trade",
    27: "invalid literal for int() with base 10: 'abc'",
    28: "invalid literal for int() with base 10: ''",
    29: "invalid literal for int() with base 10: ''",
    40: "trading_mode must be 'paper' or 'live', got ' ' — refusing to guess which account to trade",
    41: "trading_mode must be 'paper' or 'live', got '\\t' — refusing to guess which account to trade",
    42: "invalid literal for int() with base 10: ' '",
    43: "invalid literal for int() with base 10: ' '",
    44: "invalid literal for int() with base 10: '\\t'",
    45: "trading_mode must be 'paper' or 'live', got 'False' — refusing to guess which account to trade",
    46: "trading_mode must be 'paper' or 'live', got 'False' — refusing to guess which account to trade",
    47: "trading_mode must be 'paper' or 'live', got '0' — refusing to guess which account to trade",
    48: "invalid literal for int() with base 10: '4004.0'",
    49: "invalid literal for int() with base 10: '4004.9'",
}


def _without_the_accounts_and_ports() -> str:
    return '\n'.join(line for line in BASE_YAML.splitlines()
                     if not line.startswith(('ib_paper_', 'ib_live_'))) + '\n'


class TestEdgeInputs:
    @pytest.mark.parametrize('index', range(len(EDGES)))
    def test_from_yaml_and_the_container_answer_as_they_did(self, stack, index):
        tail, env, expected = EDGES[index]
        path = stack.write('trader.yaml', tail)
        stack.env(**env)
        if isinstance(expected, tuple):
            config = MMRConfig.from_yaml(path)
            assert (config.trading_mode, config.ib.account, config.ib.server_port, config.paper_trading) == expected
            assert type(config.ib.server_port) is int and type(config.ib.account) is str
            assert written_back(Container(path)) == expected
        else:
            for build in (MMRConfig.from_yaml, Container):
                with pytest.raises(expected) as refusal:
                    build(path)
                assert type(refusal.value) is expected
                assert str(refusal.value) == EDGE_MESSAGES[index]

    def test_every_refusal_has_its_message_written_out(self):
        assert sorted(EDGE_MESSAGES) == [i for i, (_, _, expected) in enumerate(EDGES)
                                         if not isinstance(expected, tuple)]

    @pytest.mark.parametrize('tail, expected', [
        ('trading_mode: paper\n', ('paper', '', 7497, True)),
        ('trading_mode: live\n', ('live', '', 7496, False)),
    ])
    def test_a_file_without_accounts_or_ports_resolves_a_blank_account_on_the_host_ports(self, stack, tail, expected):
        """config.py's own defaults: no account at all (the pin refuses it) and TWS's ports."""
        path = stack.write('trader.yaml', tail, base=_without_the_accounts_and_ports())
        assert written_back(Container(path)) == expected


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 8b. A file that states only part of the identity, or more than the rule reads
# ═════════════════════════════════════════════════════════════════════════════════════════════
# Every file above configures BOTH per-mode accounts and both ports (BASE_YAML) or neither (the
# test just above), and the one row that writes an ``ib_account`` key does so without the
# variable. Three things an ordinary trader.yaml looks like therefore had no example at all:
#
#   * the mode's OWN account missing - no line, the line with no value, or the empty text the
#     shipped template has (``ib_live_account: ''``) - while the other mode's is configured: a
#     paper-only install is exactly this file for the live mode;
#   * a YAML ``ib_account`` beside the IB_ACCOUNT variable, or beside a mode with no account;
#   * a per-mode port with no value, and a port that is no TCP port.
#
# A rule that fell back to the OTHER mode's account when the mode's own was missing, one that
# let the file's ``ib_account`` beat the variable, and a write-back that believed the file's
# ``ib_account`` when the mode had no account each passed every EXAMPLE. One generated
# property stood between them and a green suite, and the first two got past it in whole
# runs: it drew a file that resolves the PAPER mode about four times in four hundred, and one
# whose paper account is missing less than once.
#
# Each row is everything the file says about identity (the base has no account or port line).
# The answers are bb94882's: this section passes on that commit unchanged.

BOTH_ACCOUNTS = f'ib_paper_account: {PAPER_ACCOUNT}\nib_live_account: {LIVE_ACCOUNT}\n'
# config.py's own defaults, which a file with no port line gets (the host-side ports).
DEFAULT_PAPER, DEFAULT_LIVE = 7497, 7496
# Every account any row below names: what a gateway would have to manage for a fallback to
# ANY of them to start trading.
EVERY_ACCOUNT_NAMED = [PAPER_ACCOUNT, LIVE_ACCOUNT, 'DU222', 'U888', 'DU_E', 'U_E', 'DU_STATED', 'U_STATED']

NO_ACCOUNT_PAPER = ('paper', '', DEFAULT_PAPER, True)
NO_ACCOUNT_LIVE = ('live', '', DEFAULT_LIVE, False)

PARTIAL = [
    # ── the mode's OWN account is not there, the other mode's is: no account - never the other's ──
    pytest.param(f'trading_mode: paper\nib_live_account: {LIVE_ACCOUNT}\n', {}, NO_ACCOUNT_PAPER,
                 id='paper, no ib_paper_account line beside the live account'),
    pytest.param(f'trading_mode: paper\nib_paper_account:\nib_live_account: {LIVE_ACCOUNT}\n', {}, NO_ACCOUNT_PAPER,
                 id='paper, ib_paper_account with no value beside the live account'),
    pytest.param(f'trading_mode: paper\nib_paper_account: ~\nib_live_account: {LIVE_ACCOUNT}\n', {}, NO_ACCOUNT_PAPER,
                 id='paper, ib_paper_account a tilde'),
    pytest.param(f'trading_mode: paper\nib_paper_account: null\nib_live_account: {LIVE_ACCOUNT}\n', {}, NO_ACCOUNT_PAPER,
                 id='paper, ib_paper_account null'),
    pytest.param(f'trading_mode: live\nib_paper_account: {PAPER_ACCOUNT}\n', {}, NO_ACCOUNT_LIVE,
                 id='live, no ib_live_account line beside the paper account'),
    pytest.param(f'trading_mode: live\nib_paper_account: {PAPER_ACCOUNT}\nib_live_account:\n', {}, NO_ACCOUNT_LIVE,
                 id='live, ib_live_account with no value beside the paper account'),
    pytest.param(f'trading_mode: live\nib_paper_account: {PAPER_ACCOUNT}\nib_live_account: ~\n', {}, NO_ACCOUNT_LIVE,
                 id='live, ib_live_account a tilde'),
    pytest.param(f'trading_mode: live\nib_paper_account: {PAPER_ACCOUNT}\nib_live_account: null\n', {}, NO_ACCOUNT_LIVE,
                 id='live, ib_live_account null'),
    # ... and EMPTY, as config_defaults/trader.yaml ships both and a paper-only install leaves one
    pytest.param(f"trading_mode: paper\nib_paper_account: ''\nib_live_account: {LIVE_ACCOUNT}\n", {}, NO_ACCOUNT_PAPER,
                 id='paper, ib_paper_account empty beside the live account'),
    pytest.param(f"trading_mode: live\nib_paper_account: {PAPER_ACCOUNT}\nib_live_account: ''\n", {}, NO_ACCOUNT_LIVE,
                 id='live, ib_live_account empty beside the paper account'),
    # ... with the mode named by the variable, as compose and the launcher name it
    pytest.param(f'trading_mode: live\nib_live_account: {LIVE_ACCOUNT}\n', {'TRADING_MODE': 'paper'}, NO_ACCOUNT_PAPER,
                 id='TRADING_MODE=paper, the file has only the live account'),
    pytest.param(f'trading_mode: paper\nib_paper_account: {PAPER_ACCOUNT}\nib_live_account:\n', {'TRADING_MODE': 'live'},
                 NO_ACCOUNT_LIVE, id='TRADING_MODE=live, the file has only the paper account'),
    # ... with no mode named anywhere, which is paper (owner decision 14b; until then it was
    # live, BUG-87, and the first of these rows had NO account): a file with only the paper
    # account has it, and a file with only the LIVE account has none - never the live one.
    pytest.param(f'ib_paper_account: {PAPER_ACCOUNT}\n', {}, ('paper', PAPER_ACCOUNT, DEFAULT_PAPER, True),
                 id='no mode anywhere (paper, decision 14b), the file has only the paper account'),
    pytest.param(f'ib_live_account: {LIVE_ACCOUNT}\n', {}, NO_ACCOUNT_PAPER,
                 id='no mode anywhere (paper, decision 14b), the file has only the live account'),
    pytest.param(f'trading_mode:\nib_paper_account:\nib_live_account: {LIVE_ACCOUNT}\n', {}, NO_ACCOUNT_PAPER,
                 id='trading_mode with no value (paper, decision 14b), no paper account beside the live account'),
    # ... beside the EMPTY IB_ACCOUNT compose forwards
    pytest.param(f'trading_mode: paper\nib_paper_account:\nib_live_account: {LIVE_ACCOUNT}\n', {'IB_ACCOUNT': ''},
                 NO_ACCOUNT_PAPER, id='paper, no paper account, an empty IB_ACCOUNT'),
    pytest.param(f'trading_mode: live\nib_paper_account: {PAPER_ACCOUNT}\n', {'IB_ACCOUNT': ''}, NO_ACCOUNT_LIVE,
                 id='live, no live account, an empty IB_ACCOUNT'),
    # ... and the VARIABLE of the other mode's account does not stand in either
    pytest.param('trading_mode: paper\nib_paper_account:\n', {'IB_LIVE_ACCOUNT': 'U_E'}, NO_ACCOUNT_PAPER,
                 id='paper, no paper account, IB_LIVE_ACCOUNT set'),
    pytest.param('trading_mode: live\n', {'IB_PAPER_ACCOUNT': 'DU_E'}, NO_ACCOUNT_LIVE,
                 id='live, no live account, IB_PAPER_ACCOUNT set'),
    # the OTHER mode's account missing is nothing to a mode that has its own: no refusal
    pytest.param(f'trading_mode: paper\nib_paper_account: {PAPER_ACCOUNT}\nib_live_account:\n', {},
                 ('paper', PAPER_ACCOUNT, DEFAULT_PAPER, True), id='paper, the OTHER account with no value'),
    pytest.param(f'trading_mode: live\nib_paper_account:\nib_live_account: {LIVE_ACCOUNT}\n', {},
                 ('live', LIVE_ACCOUNT, DEFAULT_LIVE, False), id='live, the OTHER account with no value'),
    # what does give such a mode an account: its own variable, or IB_ACCOUNT
    pytest.param(f'trading_mode: paper\nib_paper_account:\nib_live_account: {LIVE_ACCOUNT}\n', {'IB_PAPER_ACCOUNT': 'DU_E'},
                 ('paper', 'DU_E', DEFAULT_PAPER, True), id='paper, no paper account in the file, IB_PAPER_ACCOUNT set'),
    pytest.param(f'trading_mode: live\nib_paper_account: {PAPER_ACCOUNT}\n', {'IB_LIVE_ACCOUNT': 'U_E'},
                 ('live', 'U_E', DEFAULT_LIVE, False), id='live, no live account in the file, IB_LIVE_ACCOUNT set'),
    pytest.param(f'trading_mode: live\nib_paper_account: {PAPER_ACCOUNT}\nib_live_account:\n', {'IB_ACCOUNT': 'U888'},
                 ('live', 'U888', DEFAULT_LIVE, False), id='live, no live account in the file, IB_ACCOUNT set'),

    # ── a YAML `ib_account` is never the answer ──
    # ... beside a non-empty IB_ACCOUNT, which is - in both modes, whichever kind of id either is
    pytest.param('trading_mode: paper\nib_account: U_STATED\n' + BOTH_ACCOUNTS, {'IB_ACCOUNT': 'U888'},
                 ('paper', 'U888', DEFAULT_PAPER, True), id='paper, ib_account in the file beside IB_ACCOUNT=U888'),
    pytest.param('trading_mode: live\nib_account: DU_STATED\n' + BOTH_ACCOUNTS, {'IB_ACCOUNT': 'U888'},
                 ('live', 'U888', DEFAULT_LIVE, False), id='live, ib_account in the file beside IB_ACCOUNT=U888'),
    pytest.param('trading_mode: paper\nib_account: U_STATED\n' + BOTH_ACCOUNTS, {'IB_ACCOUNT': 'DU222'},
                 ('paper', 'DU222', DEFAULT_PAPER, True), id='paper, ib_account in the file beside IB_ACCOUNT=DU222'),
    pytest.param('trading_mode: live\nib_account: DU_STATED\n' + BOTH_ACCOUNTS, {'IB_ACCOUNT': 'DU222'},
                 ('live', 'DU222', DEFAULT_LIVE, False), id='live, ib_account in the file beside IB_ACCOUNT=DU222'),
    # ... also when the file's is the one that LOOKS right for the mode and the variable's does not
    pytest.param('trading_mode: paper\nib_account: DU_STATED\n' + BOTH_ACCOUNTS, {'IB_ACCOUNT': 'U888'},
                 ('paper', 'U888', DEFAULT_PAPER, True),
                 id='paper, a paper-looking ib_account in the file beside a live-looking IB_ACCOUNT'),
    pytest.param('trading_mode: live\nib_account: U_STATED\n' + BOTH_ACCOUNTS, {'IB_ACCOUNT': 'DU222'},
                 ('live', 'DU222', DEFAULT_LIVE, False),
                 id='live, a live-looking ib_account in the file beside a paper-looking IB_ACCOUNT'),
    pytest.param('trading_mode: paper\nib_account:\n' + BOTH_ACCOUNTS, {'IB_ACCOUNT': 'U888'},
                 ('paper', 'U888', DEFAULT_PAPER, True), id='paper, ib_account with no value beside IB_ACCOUNT'),
    pytest.param('trading_mode: live\nib_account: ""\n' + BOTH_ACCOUNTS, {'IB_ACCOUNT': 'U888'},
                 ('live', 'U888', DEFAULT_LIVE, False), id='live, an empty ib_account beside IB_ACCOUNT'),
    # ... beside the EMPTY IB_ACCOUNT, and with no variable: the mode's own account
    pytest.param('trading_mode: paper\nib_account: U_STATED\n' + BOTH_ACCOUNTS, {'IB_ACCOUNT': ''},
                 ('paper', PAPER_ACCOUNT, DEFAULT_PAPER, True), id='paper, ib_account in the file beside an empty IB_ACCOUNT'),
    pytest.param('trading_mode: live\nib_account: DU_STATED\n' + BOTH_ACCOUNTS, {},
                 ('live', LIVE_ACCOUNT, DEFAULT_LIVE, False), id='live, ib_account in the file, no IB_ACCOUNT'),
    # ... and where the mode has no account of its own: none - the file's ib_account does not stand in
    pytest.param(f'trading_mode: paper\nib_account: U_STATED\nib_live_account: {LIVE_ACCOUNT}\n', {}, NO_ACCOUNT_PAPER,
                 id='paper, ib_account in the file and no ib_paper_account line'),
    pytest.param(f'trading_mode: paper\nib_account: DU_STATED\nib_paper_account:\nib_live_account: {LIVE_ACCOUNT}\n', {},
                 NO_ACCOUNT_PAPER, id='paper, a paper-looking ib_account in the file and ib_paper_account with no value'),
    pytest.param(f'trading_mode: live\nib_account: U_STATED\nib_paper_account: {PAPER_ACCOUNT}\n', {}, NO_ACCOUNT_LIVE,
                 id='live, a live-looking ib_account in the file and no ib_live_account line'),
    pytest.param(f'trading_mode: live\nib_account: U_STATED\nib_paper_account: {PAPER_ACCOUNT}\nib_live_account:\n',
                 {'IB_ACCOUNT': ''}, NO_ACCOUNT_LIVE,
                 id='live, ib_account in the file, ib_live_account with no value, an empty IB_ACCOUNT'),
    pytest.param('trading_mode: live\nib_account: U_STATED\n', {}, NO_ACCOUNT_LIVE,
                 id='live, ib_account the only account in the file'),
    pytest.param('trading_mode: paper\nib_account: DU_STATED\n', {}, NO_ACCOUNT_PAPER,
                 id='paper, ib_account the only account in the file'),

    # ── a YAML `ib_server_port` is never the answer either: not beside IB_SERVER_PORT, and
    #    not in place of a per-mode port that is not there ──
    pytest.param('trading_mode: paper\nib_server_port: 5555\n' + BOTH_ACCOUNTS, {'IB_SERVER_PORT': '4004'},
                 ('paper', PAPER_ACCOUNT, 4004, True), id='paper, ib_server_port in the file beside IB_SERVER_PORT'),
    pytest.param('trading_mode: live\nib_server_port: 5555\nib_live_port: 14003\n' + BOTH_ACCOUNTS,
                 {'IB_SERVER_PORT': '4003'}, ('live', LIVE_ACCOUNT, 4003, False),
                 id='live, ib_server_port and ib_live_port in the file beside IB_SERVER_PORT'),
    pytest.param('trading_mode: live\nib_server_port: 5555\nib_paper_port: 14004\n' + BOTH_ACCOUNTS, {},
                 ('live', LIVE_ACCOUNT, DEFAULT_LIVE, False), id='live, ib_server_port in the file and no ib_live_port line'),
    pytest.param('trading_mode: paper\nib_server_port: 5555\nib_paper_port:\nib_live_port: 14003\n' + BOTH_ACCOUNTS, {},
                 ('paper', PAPER_ACCOUNT, DEFAULT_PAPER, True),
                 id='paper, ib_server_port in the file and ib_paper_port with no value'),
    pytest.param('trading_mode: live\nib_account: U_STATED\nib_server_port: 5555\n' + BOTH_ACCOUNTS,
                 {'IB_ACCOUNT': 'DU222', 'IB_SERVER_PORT': '4004'}, ('live', 'DU222', 4004, False),
                 id='live, ib_account and ib_server_port in the file beside both variables'),

    # ── a per-mode port that is not there: config.py's default for THAT mode - not the other
    #    mode's port, and not a refusal ──
    pytest.param('trading_mode: paper\nib_paper_port:\nib_live_port: 14003\n' + BOTH_ACCOUNTS, {},
                 ('paper', PAPER_ACCOUNT, DEFAULT_PAPER, True), id='paper, ib_paper_port with no value'),
    pytest.param('trading_mode: live\nib_paper_port: 14004\nib_live_port: ~\n' + BOTH_ACCOUNTS, {},
                 ('live', LIVE_ACCOUNT, DEFAULT_LIVE, False), id='live, ib_live_port a tilde'),
    pytest.param('trading_mode: paper\nib_live_port: 14003\n' + BOTH_ACCOUNTS, {},
                 ('paper', PAPER_ACCOUNT, DEFAULT_PAPER, True), id='paper, no ib_paper_port line'),
    pytest.param('trading_mode: live\nib_paper_port: 14004\n' + BOTH_ACCOUNTS, {},
                 ('live', LIVE_ACCOUNT, DEFAULT_LIVE, False), id='live, no ib_live_port line'),
    pytest.param('trading_mode: paper\nib_paper_port: 14004\nib_live_port:\n' + BOTH_ACCOUNTS, {},
                 ('paper', PAPER_ACCOUNT, 14004, True), id='paper, the OTHER port with no value'),
    pytest.param('trading_mode: live\nib_paper_port:\nib_live_port: 14003\n' + BOTH_ACCOUNTS, {},
                 ('live', LIVE_ACCOUNT, 14003, False), id='live, the OTHER port with no value'),
    pytest.param('trading_mode: paper\nib_server_port:\nib_paper_port: 14004\n' + BOTH_ACCOUNTS, {},
                 ('paper', PAPER_ACCOUNT, 14004, True), id='paper, ib_server_port with no value'),
    # ── a port that is no TCP port: nothing checks the range, the number is the port as written
    #    (the connection attempt is what fails). Pinned so that a change is seen. ──
    pytest.param('trading_mode: paper\nib_paper_port: 0\n' + BOTH_ACCOUNTS, {},
                 ('paper', PAPER_ACCOUNT, 0, True), id='paper, ib_paper_port 0'),
    pytest.param('trading_mode: paper\nib_paper_port: -1\n' + BOTH_ACCOUNTS, {},
                 ('paper', PAPER_ACCOUNT, -1, True), id='paper, ib_paper_port -1'),
    # ... 0 included, where the file also has an ib_server_port: still never the answer
    pytest.param('trading_mode: paper\nib_server_port: 5555\nib_paper_port: 0\n' + BOTH_ACCOUNTS, {},
                 ('paper', PAPER_ACCOUNT, 0, True), id='paper, ib_paper_port 0 and ib_server_port in the file'),
    pytest.param('trading_mode: live\nib_server_port: 5555\nib_live_port: 0\n' + BOTH_ACCOUNTS, {},
                 ('live', LIVE_ACCOUNT, 0, False), id='live, ib_live_port 0 and ib_server_port in the file'),
    pytest.param('trading_mode: live\nib_live_port: 70000\n' + BOTH_ACCOUNTS, {},
                 ('live', LIVE_ACCOUNT, 70000, False), id='live, ib_live_port 70000'),
    pytest.param('trading_mode: paper\n' + BOTH_ACCOUNTS, {'IB_SERVER_PORT': '0'},
                 ('paper', PAPER_ACCOUNT, 0, True), id='paper, IB_SERVER_PORT=0'),
    pytest.param('trading_mode: live\n' + BOTH_ACCOUNTS, {'IB_SERVER_PORT': '-4003'},
                 ('live', LIVE_ACCOUNT, -4003, False), id='live, IB_SERVER_PORT=-4003'),
    pytest.param('trading_mode: live\n' + BOTH_ACCOUNTS, {'IB_SERVER_PORT': '65536'},
                 ('live', LIVE_ACCOUNT, 65536, False), id='live, IB_SERVER_PORT=65536'),
]


class TestAFileThatStatesOnlyPartOfTheIdentity:
    @pytest.mark.parametrize('lines, env, expected', PARTIAL)
    def test_from_yaml_and_the_container_answer_as_they_did(self, stack, lines, env, expected):
        path = stack.write('trader.yaml', lines, base=_without_the_accounts_and_ports())
        stack.env(**env)
        config = MMRConfig.from_yaml(path)
        assert (config.trading_mode, config.ib.account, config.ib.server_port, config.paper_trading) == expected
        assert type(config.ib.server_port) is int and type(config.ib.account) is str
        container = Container(path)
        assert written_back(container) == expected
        assert typed(container) == expected

    @pytest.mark.parametrize('lines, env, expected', PARTIAL)
    def test_the_trader_is_built_with_that_account_and_port_and_never_starts_without_an_account(
            self, stack, lines, env, expected):
        """What ``trader_service.py`` builds from such a file. Where the mode has no account
        the Trader holds none, and the real pin refuses to start - against a gateway that
        manages every account any of these files or variables names, so no fallback to the
        other mode's account, or to the file's ``ib_account``, could have passed it."""
        path = stack.write('trader.yaml', lines, base=_without_the_accounts_and_ports())
        stack.env(**env)
        _, account, port, paper = expected
        trader = stack.trader(Container(path))
        assert (trader.ib_account, trader.ib_server_port, trader.paper_trading) == (account, port, paper)
        if account == '':
            with pytest.raises(AccountNotPinnedError, match='no ib_account configured'):
                trader._assert_account_pinned(EVERY_ACCOUNT_NAMED)

    def test_the_rows_cover_both_modes_and_both_ways_an_account_is_missing(self):
        """So that the table cannot shrink to one mode, or to absent-only, unnoticed."""
        rows = [(param.values[0], param.values[1], param.values[2]) for param in PARTIAL]
        for mode, own, other in (('paper', 'ib_paper_account', 'ib_live_account'),
                                 ('live', 'ib_live_account', 'ib_paper_account')):
            missing = [lines for lines, env, expected in rows
                       if expected[:2] == (mode, '') and f'{other}: ' in lines and 'TRADING_MODE' not in env]
            assert any(f'{own}:' not in lines for lines in missing), f'{mode}: own account ABSENT beside the other'
            assert any(f'{own}:\n' in lines for lines in missing), f'{mode}: own account with NO VALUE beside the other'
            beside_the_variable = [lines for lines, env, expected in rows
                                   if expected[0] == mode and env.get('IB_ACCOUNT') and 'ib_account: ' in lines]
            assert beside_the_variable, f'{mode}: a YAML ib_account beside a non-empty IB_ACCOUNT'
            assert any(expected[:2] == (mode, '') and 'ib_account: ' in lines for lines, env, expected in rows), \
                f'{mode}: a YAML ib_account where the mode has no account'


class TestWhatFailsBeforeTheRuleIsAsked:
    """The order of from_yaml: every key is read (and converted) first, the mode judged last.
    The extracted rule is asked after that loop - not before it, and not instead of it."""

    @pytest.mark.parametrize('lines, env', [
        pytest.param('trading_mode: papr\n', {'ZMQ_RPC_SERVER_PORT': 'abc'}, id='the variable of a port that is not about identity'),
        pytest.param('trading_mode: papr\nzmq_messagebus_server_port: abc\n', {}, id='the same in the file'),
    ])
    def test_a_junk_value_of_another_key_is_reported_before_a_junk_mode(self, stack, lines, env):
        path = stack.write('trader.yaml', lines, base=_without_the_accounts_and_ports().replace(
            'zmq_messagebus_server_port: 1\n', ''))
        stack.env(**env)
        for build in (MMRConfig.from_yaml, Container):
            with pytest.raises(ValueError) as refusal:
                build(path)
            assert type(refusal.value) is ValueError
            assert str(refusal.value) == "invalid literal for int() with base 10: 'abc'"

    @pytest.mark.parametrize('text, kind', [
        pytest.param('- trading_mode: paper\n- ib_paper_account: DU111\n', 'list', id='a list'),
        pytest.param('paper\n', 'str', id='a word'),
        pytest.param('4004\n', 'int', id='a number'),
    ])
    def test_a_file_that_is_not_a_mapping_fails_as_it_always_did(self, stack, text, kind):
        """An AttributeError from the first key lookup - not a different failure raised
        from inside the rule."""
        path = stack.tmp_path / 'not_a_mapping.yaml'
        path.write_text(text)
        for build in (MMRConfig.from_yaml, Container):
            with pytest.raises(AttributeError) as failure:
                build(str(path))
            assert type(failure.value) is AttributeError
            assert str(failure.value) == f"'{kind}' object has no attribute 'get'"


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 9. The extracted function against the same evidence
# ═════════════════════════════════════════════════════════════════════════════════════════════
# Added with trader/trading/service_identity.py. Sections 1-8b pass on the code as it was
# before the extraction and still go through the real from_yaml / Container; this section asks
# the pure function the same questions directly, compares it with the rule as it was written
# inline for every generated file and environment, and asks whether it and from_yaml can
# ever disagree.

def function_answer(document: dict, env: dict, rule=None) -> str:
    """resolve_identity's answer (or another ``rule``'s) in the form the recorded table's
    first column has."""
    try:
        mode, account, port, paper = (rule or resolve_identity)(document, env)
    except ValueError as refusal:
        return f'REFUSED {type(refusal).__name__}: {refusal}'
    return f'identity mode={mode} account={account} port={port} paper={paper}'


def cells_that_differ_from_the_recorded_table(rule=None, also_in_the_file=None) -> list:
    """Every lattice cell ``rule`` (default: resolve_identity) answers differently from the
    recorded table. ``also_in_the_file``: extra keys put into every cell's document."""
    recorded = read_recorded()
    documents = {label: {**yaml.safe_load(BASE_YAML + tail), **(also_in_the_file or {})}
                 for label, tail in YAML_MODE.items()}
    moved = []
    for labels, yaml_label, env in lattice_cells():
        environment = {name: value for name, value in env.items() if value is not None}
        today = function_answer(documents[yaml_label], environment, rule)
        before = recorded[labels].split(' | ')[0]
        if today != before:
            moved.append(f'{labels}: recorded {before!r}, today {today!r}')
    return moved


class TestTheExtractedFunctionAgainstTheRecordedAnswers:
    def test_every_cell_is_resolved_as_the_inline_code_resolved_it_at_a46ee8a(self):
        """THE comparison of the extraction: the table of the pure function, generated here
        for all 1,260 cells, against what MMRConfig.from_yaml answered before the function
        existed - cell by cell."""
        moved = cells_that_differ_from_the_recorded_table()
        assert not moved, f'{len(moved)} of 1260 cells differ:\n' + '\n'.join(moved[:12])

    @pytest.mark.parametrize('never_the_answer', [
        {'ib_account': 'U_STATED'}, {'ib_account': 'DU_STATED', 'ib_server_port': 5555},
        {'ib_account': None, 'ib_server_port': None}, {'ib_account': ''}, {'ib_account': ' ', 'ib_server_port': '5555'},
        {'ib_account': 12345, 'ib_server_port': 1}, {'ib_account': True, 'ib_server_port': True},
        {'ib_account': False, 'ib_server_port': 0}, {'ib_server_port': 65535},
    ], ids=['a live-looking id', 'a paper-looking id and a port', 'both with no value', 'an empty account',
            'a blank account and a port as text', 'numbers', 'true', 'false and zero', 'a port alone'])
    def test_a_yaml_ib_account_and_ib_server_port_in_every_file_move_no_cell(self, never_the_answer):
        """A YAML ``ib_account`` / ``ib_server_port`` is never the answer: with the keys in
        every document - an id of either kind, a port, no value, empty or blank text, values
        that are not text - all 1,260 cells are still the recorded ones, the 630 with a
        non-empty IB_ACCOUNT and the 840 with IB_SERVER_PORT included."""
        moved = cells_that_differ_from_the_recorded_table(also_in_the_file=never_the_answer)
        assert not moved, f'{len(moved)} of 1260 cells differ:\n' + '\n'.join(moved[:12])

    def test_paper_trading_in_the_environment_never_changes_the_identity(self):
        """A third of the lattice differs only in PAPER_TRADING: the function does not read
        it (what it changes is past the write-back - section 6)."""
        document = yaml.safe_load(BASE_YAML + 'trading_mode: paper\n')
        for value in ('true', 'false', '', 'flase'):
            assert resolve_identity(document, {'PAPER_TRADING': value}) == resolve_identity(document, {})

    @pytest.mark.parametrize('index', range(len(EDGES)))
    def test_every_edge_input_gets_the_same_answer_or_the_same_refusal(self, index):
        tail, env, expected = EDGES[index]
        document = yaml.safe_load(BASE_YAML + tail)
        if isinstance(expected, tuple):
            identity = resolve_identity(document, env)
            assert isinstance(identity, ServiceIdentity) and tuple(identity) == expected
            assert type(identity.port) is int and type(identity.account) is str
        else:
            with pytest.raises(expected) as refusal:
                resolve_identity(document, env)
            assert type(refusal.value) is expected and str(refusal.value) == EDGE_MESSAGES[index]

    @pytest.mark.parametrize('lines, env, expected', PARTIAL)
    def test_every_file_that_states_only_part_of_the_identity_gets_the_same_answer(self, lines, env, expected):
        """Section 8b, asked of the function: a mode whose own account is missing has NO
        account (never the other mode's), a YAML ``ib_account`` is never the answer (beside
        IB_ACCOUNT, or where the mode has no account), a port with no value is that mode's
        default, and a number that is no TCP port is the port as written."""
        document = yaml.safe_load(_without_the_accounts_and_ports() + lines)
        identity = resolve_identity(document, env)
        assert isinstance(identity, ServiceIdentity) and tuple(identity) == expected
        assert type(identity.port) is int and type(identity.account) is str

    def test_normalise_mode_refuses_with_the_message_from_yaml_always_had(self):
        with pytest.raises(ValueError) as refusal:
            normalise_mode(' Papr ')
        assert str(refusal.value) == ("trading_mode must be 'paper' or 'live', got ' Papr ' — "
                                      "refusing to guess which account to trade")

    def test_the_functions_defaults_are_config_pys(self):
        """The function is handed the dataclass defaults no other way than by repeating
        them; this holds the two to each other."""
        assert DEFAULT_MODE == MMRConfig().trading_mode == 'paper'       # owner decision 14b (it was 'live')
        assert MMRConfig().paper_trading is (DEFAULT_MODE == 'paper') is True
        assert DEFAULT_PAPER_PORT == IBConfig().paper_port == IB_PAPER_PORT
        assert DEFAULT_LIVE_PORT == IBConfig().live_port == IB_LIVE_PORT
        assert IBConfig().paper_account == IBConfig().live_account == ''
        # A default-constructed config is ONE identity: the mode's port, never paper on the live port.
        assert MMRConfig().ib.server_port == IBConfig().server_port == DEFAULT_PAPER_PORT
        assert tuple(resolve_identity({}, {})) == ('paper', '', DEFAULT_PAPER_PORT, True)
        assert tuple(resolve_identity({}, {})) == (
            MMRConfig().trading_mode, MMRConfig().ib.account, MMRConfig().ib.server_port, MMRConfig().paper_trading)
        assert tuple(resolve_identity({'trading_mode': 'paper'}, {})) == ('paper', '', DEFAULT_PAPER_PORT, True)
        assert tuple(resolve_identity({'trading_mode': 'live'}, {})) == ('live', '', DEFAULT_LIVE_PORT, False)


# ── an oracle of its own ─────────────────────────────────────────────────────────────────────
# The comparisons above have their answers written out. The properties below generate files
# and environments, and need something to compare the function WITH. from_yaml will not do:
# it calls the function, so the two agree whatever the function answers. What could object
# was a contract inside the function (nothing, with deal switched off) and one comparison
# with the per-mode fields from_yaml's loop fills, which says nothing where IB_ACCOUNT is
# set. So the rule as config.py spelt it before the extraction is written out here, and the
# function is compared with THAT for every generated input.

def the_inline_rule_at_a46ee8a(raw: dict, env: dict) -> tuple:
    """``MMRConfig.from_yaml`` as it stood before the extraction, as a function of the parsed
    file and an environment: (mode, account, port, paper flag), or the exception it raised.

    The lines are that commit's - the key loop (trader/config.py 142-173 at bb94882) and the
    23 lines the extraction replaced by a call (192-214) - with ``os.getenv(NAME)`` written
    ``env.get(NAME)`` and nothing else changed. Left out: opening the file, the two API-key
    fallbacks and the path expansion, none of which reads a mode, an account or a port.
    Compare with ``git show bb94882:trader/config.py``.

    FROZEN. The loop starts from the dataclass defaults, and those were that commit's:
    ``trading_mode = 'live'``, ``paper_trading = False``, ``ib.server_port = 7496``. They are
    written out below. While this copy took them from ``MMRConfig()`` it followed config.py:
    the day the default mode changed (owner decision 14b) it answered paper where bb94882
    answered live, and every comparison with it went on passing - an oracle that moves with
    what it judges.
    """
    config = MMRConfig()
    config.trading_mode, config.paper_trading, config.ib.server_port = 'live', False, 7496

    for flat_key, nested_path in config._FLAT_KEY_MAP.items():
        # Check env var override first (uppercase)
        env_val = env.get(flat_key.upper())
        yaml_val = raw.get(flat_key)

        value = env_val if env_val is not None else yaml_val
        if value is None:
            continue

        if len(nested_path) == 1:
            # Top-level field
            attr = nested_path[0]
            current_val = getattr(config, attr)
            setattr(config, attr, type(current_val)(value) if current_val is not None else value)
        elif len(nested_path) == 2:
            # Nested field
            section = getattr(config, nested_path[0])
            attr = nested_path[1]
            current_val = getattr(section, attr)
            if isinstance(current_val, bool):
                setattr(section, attr, str(value).strip().lower() in ('1', 'true', 'yes', 'on'))
            elif isinstance(current_val, int):
                setattr(section, attr, int(value))
            else:
                setattr(section, attr, str(value))

    mode = str(config.trading_mode or '').strip().lower()
    if mode not in ('paper', 'live'):
        raise ValueError(
            f"trading_mode must be 'paper' or 'live', got {config.trading_mode!r} — "
            f"refusing to guess which account to trade")
    config.trading_mode = mode

    # Derive paper_trading flag from trading_mode
    config.paper_trading = config.trading_mode == 'paper'

    # Auto-resolve active account from trading_mode unless IB_ACCOUNT env var is set.
    if not env.get('IB_ACCOUNT'):
        if config.trading_mode == 'paper':
            config.ib.account = config.ib.paper_account
        else:
            config.ib.account = config.ib.live_account

    # Auto-resolve active port from trading_mode unless IB_SERVER_PORT env var is set.
    if not env.get('IB_SERVER_PORT'):
        if config.trading_mode == 'paper':
            config.ib.server_port = config.ib.paper_port
        else:
            config.ib.server_port = config.ib.live_port

    return (config.trading_mode, config.ib.account, config.ib.server_port, config.paper_trading)


def names_a_mode(raw: dict, env: dict) -> bool:
    """Whether anything states a mode: the TRADING_MODE variable when it is SET (an empty one
    is a statement - of no mode, and refuses), else a value for the file's ``trading_mode``."""
    return env.get('TRADING_MODE') is not None or raw.get('trading_mode') is not None


def the_rule_since_decision_14b(raw: dict, env: dict) -> tuple:
    """What the configuration answers since owner decision 14b (2026-12-13), stated with the
    frozen rule and nothing else:

      * something names a mode - exactly what bb94882 answered (or refused);
      * nothing does - what bb94882 answered for the SAME file and environment with
        ``trading_mode: paper`` written in the file. "A mode that nothing names is paper",
        and nothing else of the identity moves: the same account rule, the same port rule,
        the same refusals in the same order.
    """
    if names_a_mode(raw, env):
        return the_inline_rule_at_a46ee8a(raw, env)
    return the_inline_rule_at_a46ee8a({**raw, 'trading_mode': 'paper'}, env)


class TestTheInlineRuleWrittenOutHereIsTheOneRecorded:
    """An oracle is only as good as its own evidence. The copy above is held to everything
    that was recorded from bb94882 through the real from_yaml: the 1,260-cell table and every
    example whose answer is written out in sections 8 and 8b - where something names a mode.
    Where nothing does it must answer LIVE, as that commit did (the copy is frozen), and the
    decided rule built from it must answer what is recorded today."""

    def test_it_reproduces_the_recorded_table_cell_by_cell(self):
        """The decided rule gives every one of the 1,260 cells; the frozen copy gives all but
        the 72 in which nothing names a mode, and answers the LIVE identity in each of those
        (so it has not followed config.py's default)."""
        moved = cells_that_differ_from_the_recorded_table(rule=the_rule_since_decision_14b)
        assert not moved, f'{len(moved)} of 1260 cells differ:\n' + '\n'.join(moved[:12])
        frozen = cells_that_differ_from_the_recorded_table(rule=the_inline_rule_at_a46ee8a)
        assert len(frozen) == 72
        for line in frozen:
            assert line.startswith(("('absent', 'unset', ", "('null', 'unset', ")), line
            assert "recorded 'identity mode=paper " in line and "today 'identity mode=live " in line, line

    def test_it_reproduces_every_edge_input_and_every_refusal_word_for_word(self):
        wrong = []
        for index, (tail, env, expected) in enumerate(EDGES):
            document = yaml.safe_load(BASE_YAML + tail)
            if isinstance(expected, tuple):
                answer = the_inline_rule_at_a46ee8a(document, env)
                if answer != expected:
                    wrong.append(f'row {index}: expected {expected!r}, the copy {answer!r}')
            else:
                with pytest.raises(expected) as refusal:
                    the_inline_rule_at_a46ee8a(document, env)
                if type(refusal.value) is not expected or str(refusal.value) != EDGE_MESSAGES[index]:
                    wrong.append(f'row {index}: expected {expected.__name__}: {EDGE_MESSAGES[index]!r}, '
                                 f'the copy {type(refusal.value).__name__}: {refusal.value}')
        assert not wrong, '\n'.join(wrong)

    def test_it_reproduces_every_file_that_states_only_part_of_the_identity(self):
        """Every row that names a mode, by the frozen copy; every row, by the decided rule.
        The three rows in which nothing names one are the ones the frozen copy answers LIVE."""
        wrong, nothing_names_a_mode = [], []
        for param in PARTIAL:
            lines, env, expected = param.values
            document = yaml.safe_load(_without_the_accounts_and_ports() + lines)
            answer = the_rule_since_decision_14b(document, env)
            if answer != expected:
                wrong.append(f'{param.id}: expected {expected!r}, the decided rule {answer!r}')
            frozen = the_inline_rule_at_a46ee8a(document, env)
            if names_a_mode(document, env):
                if frozen != expected:
                    wrong.append(f'{param.id}: expected {expected!r}, the copy {frozen!r}')
            else:
                nothing_names_a_mode.append(param.id)
                if frozen[0] != 'live' or expected[0] != 'paper':
                    wrong.append(f'{param.id}: the copy {frozen!r}, expected {expected!r}')
        assert not wrong, '\n'.join(wrong)
        assert len(nothing_names_a_mode) == 3, nothing_names_a_mode


# ── generated files and environments ──────────────────────────────────────────────────────────
# Two families. ANY: values a trader.yaml or an environment can actually hold for the keys the
# rule reads - usable ones and every kind of unusable one. Three in four of these end in a
# refusal and one in a hundred resolves paper: good for "the same refusal, word for word", and
# nearly blind to which ACCOUNT a mode gets. THAT RESOLVES: a mode is always named, paper as
# often as live, and every port is a number - so every example reaches the account and port
# rule, with each account and port key of the file absent, written with no value, or holding
# a value (an ``ib_account`` key included) and each variable unset, empty or set.

_TEXT = st.text(alphabet=st.sampled_from('paperlivPL 0123456789.-,\tDU '), max_size=7)
_MODE_VALUES = st.one_of(st.none(), st.sampled_from(['paper', 'live', 'Paper', ' LIVE ', 'papr', '', ' ']),
                         _TEXT, st.booleans(), st.integers(min_value=-2, max_value=5))
_ACCOUNT_VALUES = st.one_of(st.none(), st.sampled_from(['DU111', 'U999', 'DF7', '', ' ', '\t', ' DU111 ', 'U999\n']), _TEXT,
                            st.integers(min_value=0, max_value=99999), st.booleans())
_PORT_VALUES = st.one_of(st.none(), st.integers(min_value=-5, max_value=70000), st.sampled_from(['4004', ' 4003 ', 'abc', '', '40.5']),
                         _TEXT, st.floats(allow_nan=True, allow_infinity=True), st.booleans(),
                         st.lists(st.integers(min_value=0, max_value=9), max_size=2))
_VARIABLE = st.one_of(st.none(), st.sampled_from(['', 'paper', 'live', 'Paper', ' live', '4004', '4003', 'abc', 'DU222', 'U888',
                                                  ' ', '\t', ' U888 ', 'DU222\n']), _TEXT)
_DOCUMENTS = st.fixed_dictionaries({}, optional={
    'trading_mode': _MODE_VALUES, 'ib_account': _ACCOUNT_VALUES,
    'ib_paper_account': _ACCOUNT_VALUES, 'ib_live_account': _ACCOUNT_VALUES,
    'ib_paper_port': _PORT_VALUES, 'ib_live_port': _PORT_VALUES, 'ib_server_port': _PORT_VALUES,
    'paper_trading': st.booleans()})
_ENVIRONMENTS = st.fixed_dictionaries({}, optional={
    name: _VARIABLE for name in ('TRADING_MODE', 'IB_ACCOUNT', 'IB_SERVER_PORT', 'IB_PAPER_ACCOUNT',
                                 'IB_LIVE_ACCOUNT', 'IB_PAPER_PORT', 'IB_LIVE_PORT', 'PAPER_TRADING')}
).map(lambda env: {name: value for name, value in env.items() if value is not None})
ANY_FILE_AND_ENVIRONMENT = st.tuples(_DOCUMENTS, _ENVIRONMENTS)

_SPELLINGS = (str, str, str.upper, str.capitalize, lambda mode: f' {mode}', lambda mode: f'{mode}\t\n')
_AN_ID = st.sampled_from(['DU111', 'U999', 'DU222', 'U888', 'DF7', 'I5'])
# In a file: no value (None), an id, or text / a value of another kind that is still an account.
_AN_ACCOUNT_IN_A_FILE = st.one_of(st.none(), st.none(), _AN_ID, _AN_ID, _AN_ID,
                                  st.sampled_from(['', ' ', ' DU111 ', 'U999\n', 12345, True]))
_AN_ACCOUNT_VARIABLE = st.one_of(st.just(''), _AN_ID, _AN_ID, st.sampled_from([' ', ' U888 ', 'DU222\n']))
_A_PORT = st.integers(min_value=1, max_value=65535)
_A_PORT_IN_A_FILE = st.one_of(st.none(), st.none(), _A_PORT, _A_PORT, _A_PORT,
                              st.sampled_from([0, -1, 70000, '4004', ' 4003 ', 4004.9, True]))
_A_PORT_VARIABLE = st.one_of(_A_PORT.map(str), _A_PORT.map(str), st.sampled_from([' 4004 ', '0', '-1', '70000']))


@st.composite
def a_file_and_environment_that_resolve(draw):
    """(document, environment) on which the rule ANSWERS: never a refusal."""
    mode = draw(st.sampled_from(['paper', 'live']))
    spelt = draw(st.sampled_from(_SPELLINGS))(mode)
    document = draw(st.fixed_dictionaries({}, optional={
        'ib_account': _AN_ACCOUNT_IN_A_FILE,
        'ib_paper_account': _AN_ACCOUNT_IN_A_FILE, 'ib_live_account': _AN_ACCOUNT_IN_A_FILE,
        'ib_paper_port': _A_PORT_IN_A_FILE, 'ib_live_port': _A_PORT_IN_A_FILE, 'ib_server_port': _A_PORT_IN_A_FILE,
        'paper_trading': st.booleans()}))
    # The per-mode variables are rarer than the keys of the file (one draw in three), so that
    # "the file is all there is" stays the common case.
    env = draw(st.fixed_dictionaries({}, optional={
        'IB_ACCOUNT': _AN_ACCOUNT_VARIABLE, 'IB_SERVER_PORT': _A_PORT_VARIABLE,
        'PAPER_TRADING': st.sampled_from(['true', 'false', ''])}))
    for name, values in (('IB_PAPER_ACCOUNT', _AN_ACCOUNT_VARIABLE), ('IB_LIVE_ACCOUNT', _AN_ACCOUNT_VARIABLE),
                         ('IB_PAPER_PORT', _A_PORT_VARIABLE), ('IB_LIVE_PORT', _A_PORT_VARIABLE)):
        if draw(st.integers(min_value=0, max_value=2)) == 0:
            env[name] = draw(values)
    named_by = draw(st.sampled_from(['the file', 'the variable', 'the variable, against the file']))
    if named_by == 'the file':
        document['trading_mode'] = spelt
    else:
        env['TRADING_MODE'] = spelt
        if named_by == 'the variable, against the file':
            document['trading_mode'] = 'live' if mode == 'paper' else 'paper'
    return document, env


# The inputs the review of this package was answered with, tried in EVERY run of the
# properties below and not only when they are drawn: the mode's own account missing beside
# the other mode's (absent, and written with no value), a YAML ib_account beside IB_ACCOUNT
# and beside a mode with no account, a per-mode port with no value, a port that is no port.
ALWAYS_TRIED = [
    ({'trading_mode': 'paper', 'ib_live_account': 'U999'}, {}),
    ({'trading_mode': 'paper', 'ib_paper_account': None, 'ib_live_account': 'U999'}, {'IB_ACCOUNT': ''}),
    ({'trading_mode': 'live', 'ib_paper_account': 'DU111'}, {}),
    ({'trading_mode': 'live', 'ib_paper_account': 'DU111', 'ib_live_account': None}, {}),
    ({'ib_paper_account': 'DU111', 'ib_live_account': None}, {'TRADING_MODE': 'live'}),
    ({'trading_mode': 'paper', 'ib_account': 'U_STATED', 'ib_paper_account': 'DU111', 'ib_live_account': 'U999'},
     {'IB_ACCOUNT': 'U888'}),
    ({'trading_mode': 'live', 'ib_account': 'DU_STATED', 'ib_paper_account': 'DU111', 'ib_live_account': 'U999'},
     {'IB_ACCOUNT': 'DU222'}),
    ({'trading_mode': 'live', 'ib_account': '', 'ib_live_account': 'U999'}, {'IB_ACCOUNT': 'U888'}),
    ({'trading_mode': 'paper', 'ib_account': 'DU_STATED', 'ib_live_account': 'U999'}, {}),
    ({'trading_mode': 'live', 'ib_account': 'U_STATED', 'ib_paper_account': 'DU111', 'ib_live_account': None}, {}),
    ({'trading_mode': 'paper', 'ib_paper_port': None, 'ib_live_port': 14003}, {}),
    ({'trading_mode': 'live', 'ib_paper_port': 14004, 'ib_live_port': None, 'ib_live_account': None}, {}),
    ({'trading_mode': 'paper', 'ib_paper_port': 0}, {'IB_SERVER_PORT': '70000'}),
    ({'trading_mode': 'paper', 'ib_server_port': 5555, 'ib_paper_port': None, 'ib_live_port': 14003}, {}),
    ({'trading_mode': 'live', 'ib_server_port': 5555, 'ib_live_port': 14003}, {'IB_SERVER_PORT': '4003'}),
    ({'trading_mode': 'paper', 'ib_paper_account': False, 'ib_live_account': 'U999'}, {}),
    ({'trading_mode': 'live', 'ib_paper_account': 'DU111', 'ib_live_account': ''}, {}),
    ({'trading_mode': 'paper', 'ib_server_port': 5555, 'ib_paper_port': 0}, {}),
    ({'trading_mode': 'live', 'ib_paper_port': None, 'ib_live_port': 14003, 'ib_paper_account': None,
      'ib_live_account': 'U999'}, {}),
    ({'trading_mode': 'paper', 'ib_account': 'DU_STATED', 'ib_paper_account': 'DU111'}, {'IB_ACCOUNT': 'U888'}),
]

# Owner decision 14b, tried in every run of the properties that take ANY file and environment:
# nothing names a mode (no key, the key with no value) - beside both accounts, beside only the
# live one, beside IB_ACCOUNT / IB_SERVER_PORT, beside a port that refuses - and an EMPTY
# TRADING_MODE or an empty text in the file, which are statements and still refuse.
ALWAYS_TRIED_SINCE_14B = [
    ({}, {}),
    ({'ib_paper_account': 'DU111', 'ib_live_account': 'U999', 'ib_paper_port': 14004, 'ib_live_port': 14003}, {}),
    ({'trading_mode': None, 'ib_paper_account': 'DU111', 'ib_live_account': 'U999'}, {}),
    ({'trading_mode': None, 'ib_live_account': 'U999'}, {'IB_ACCOUNT': ''}),
    ({'ib_paper_account': 'DU111', 'ib_live_account': 'U999'}, {'IB_ACCOUNT': 'U888', 'IB_SERVER_PORT': '4003'}),
    ({'ib_paper_account': 'DU111', 'ib_live_account': 'U999', 'paper_trading': False}, {'PAPER_TRADING': 'false'}),
    ({'ib_paper_port': 'abc', 'ib_live_account': 'U999'}, {}),
    ({'ib_paper_account': 'DU111', 'ib_live_account': 'U999'}, {'TRADING_MODE': ''}),
    ({'trading_mode': None, 'ib_paper_account': 'DU111'}, {'TRADING_MODE': ' '}),
    ({'trading_mode': '', 'ib_paper_account': 'DU111', 'ib_live_account': 'U999'}, {}),
    ({'trading_mode': False, 'ib_paper_account': 'DU111', 'ib_live_account': 'U999'}, {}),
]

# What a file and an environment can make the configuration raise: the mode refusal, and a
# port that is not a whole number (int() raises ValueError for text and NaN, TypeError for a
# list, OverflowError for infinity).
REFUSALS = (ValueError, TypeError, OverflowError)


def _outcome(build):
    """What ``build`` returns, or the REFUSAL it raises, as (type name, message).

    Nothing else is an answer. In particular deal's ContractError (an AssertionError) is let
    through and fails the test: a violated postcondition of resolve_identity is a defect, not
    a refusal to start. from_yaml and the Container's write-back call that same function, so
    when this caught every Exception a contract that fired was a refusal on all three sides
    - the same one, whenever deal worded it the same - and the property below passed on it.
    """
    try:
        return build()
    except REFUSALS as refusal:
        return (type(refusal).__name__, str(refusal))


def _always_tried(test):
    for case in ALWAYS_TRIED:
        test = example(case=case)(test)
    return test


def _always_tried_since_14b(test):
    for case in ALWAYS_TRIED_SINCE_14B:
        test = example(case=case)(test)
    return test


class TestTheFunctionIsTheInlineRule:
    """resolve_identity against the rule as it was written inline, with no file, no process
    environment and no contract in between. Every example is one comparison of two answers:
    it holds or fails the same with deal switched off, and does not depend on which fields
    from_yaml's loop happens to fill.

    Since owner decision 14b the function is NOT the inline rule in one place, and the
    comparison says exactly where: something names a mode - the frozen rule's answer, word
    for word; nothing does - the frozen rule's answer for the same file with ``paper`` in it
    (``the_rule_since_decision_14b``)."""

    @given(case=a_file_and_environment_that_resolve())
    @_always_tried
    @settings(max_examples=2000, deadline=None)
    def test_for_every_file_and_environment_that_resolve(self, case):
        """For ALL of them the function gives the four values the inline code gave - which
        account a mode gets when its own is missing, when the file also has an ``ib_account``,
        when IB_ACCOUNT is set beside either; which port, when one has no value."""
        document, env = case
        before = the_inline_rule_at_a46ee8a(document, env)      # never a refusal: these all resolve
        identity = resolve_identity(document, env)
        assert tuple(identity) == before
        assert type(identity.account) is str and type(identity.port) is int and type(identity.paper_trading) is bool

    @given(case=ANY_FILE_AND_ENVIRONMENT)
    @_always_tried
    @_always_tried_since_14b
    @settings(max_examples=2000, deadline=None)
    def test_for_any_file_and_environment_the_same_answer_or_the_same_refusal(self, case):
        """For ALL values the keys can hold, unusable ones included: the same four values,
        or the same exception with the same message. A refusal the function ADDS where the
        inline code answered is a difference like any other."""
        document, env = case
        today = _outcome(lambda: tuple(resolve_identity(document, env)))
        assert today == _outcome(lambda: the_rule_since_decision_14b(document, env))
        before = _outcome(lambda: the_inline_rule_at_a46ee8a(document, env))
        if names_a_mode(document, env):
            # A mode that IS stated is read exactly as it was: the same four values or the same refusal.
            assert today == before
        elif len(today) == 4:
            # Nothing names one: paper, on the account and port the paper mode has - where
            # bb94882 answered live. An EMPTY variable is not "nothing" (names_a_mode).
            mode, account, port, paper = today
            assert (mode, paper) == ('paper', True) and before[0] == 'live'
            if not env.get('IB_ACCOUNT'):
                stated = env['IB_PAPER_ACCOUNT'] if 'IB_PAPER_ACCOUNT' in env else document.get('ib_paper_account')
                assert account == ('' if stated is None else str(stated))
            else:
                assert account == env['IB_ACCOUNT'] == before[1]        # IB_ACCOUNT still replaces it
            if env.get('IB_SERVER_PORT'):
                assert port == int(env['IB_SERVER_PORT']) == before[2]  # and IB_SERVER_PORT the port
        else:
            # ... or the refusal bb94882 raised for the same input (a port that is no whole
            # number: read before the mode is judged).
            assert today == before

    def test_the_any_family_reaches_files_in_which_nothing_names_a_mode(self, monkeypatch):
        """What the property above is worth for decision 14b, counted with a fixed seed: how
        often the generator draws a file and environment in which nothing names a mode, and
        how often such a draw RESOLVES (so that the paper identity is compared, not only a
        port refusal).

        The sample is the same in every process: ``derandomize`` alone fixes it only for one
        set of imported modules, because Hypothesis draws part of its values from the literals
        of every module of this repository the process has imported (the note in
        tests/test_loop_engine_exits.py, ``_a_sample_that_is_the_same_in_every_process``, has
        the measurement). In the whole run of 2026-12-18 this count was 2 where 3 are asked,
        in one process of eight, and 3 or more with the file run alone."""
        from hypothesis.internal.cache import LRUCache
        from hypothesis.internal.conjecture import providers
        monkeypatch.setattr(providers, '_get_local_constants', lambda: providers.Constants())
        monkeypatch.setattr(providers, 'CONSTANTS_CACHE', LRUCache(1024))
        seen = {'drawn': 0, 'nothing names a mode': 0, 'and it resolves': 0, 'beside IB_ACCOUNT': 0,
                'an empty TRADING_MODE over a file with no mode': 0}

        @given(case=ANY_FILE_AND_ENVIRONMENT)
        @settings(max_examples=600, deadline=None, derandomize=True, database=None)
        def count(case):
            document, env = case
            seen['drawn'] += 1
            if env.get('TRADING_MODE') == '' and document.get('trading_mode') is None:
                seen['an empty TRADING_MODE over a file with no mode'] += 1
            if names_a_mode(document, env):
                return
            seen['nothing names a mode'] += 1
            if len(_outcome(lambda: tuple(resolve_identity(document, env)))) == 4:
                seen['and it resolves'] += 1
                seen['beside IB_ACCOUNT'] += bool(env.get('IB_ACCOUNT'))

        count()
        assert seen['drawn'] >= 500, seen
        assert seen['nothing names a mode'] >= 0.15 * seen['drawn'], seen
        assert seen['and it resolves'] >= 0.03 * seen['drawn'], seen
        assert seen['beside IB_ACCOUNT'] >= 3, seen
        assert seen['an empty TRADING_MODE over a file with no mode'] >= 3, seen

    def test_the_files_that_resolve_reach_both_modes_and_every_shape_that_was_missed(self):
        """What the first property is worth: the generator it draws from, counted. The
        property this file had before drew a file that resolves PAPER four times in four
        hundred, which is how a paper-only fallback to the live account passed it. Counted
        with a fixed seed, so this is the same count in every run."""
        seen = {'paper': 0, 'live': 0, 'own account missing beside the other': 0,
                'ib_account in the file beside IB_ACCOUNT': 0, 'ib_account in the file and no account for the mode': 0,
                'own port with no value': 0}

        @given(case=a_file_and_environment_that_resolve())
        @settings(max_examples=600, deadline=None, derandomize=True, database=None)
        def count(case):
            document, env = case
            mode, account, _, _ = the_inline_rule_at_a46ee8a(document, env)
            other = 'live' if mode == 'paper' else 'paper'
            seen[mode] += 1

            def stated(key):
                return env[key.upper()] if key.upper() in env else document.get(key)

            if not env.get('IB_ACCOUNT') and stated(f'ib_{mode}_account') is None and stated(f'ib_{other}_account'):
                seen['own account missing beside the other'] += 1
            if env.get('IB_ACCOUNT') and document.get('ib_account'):
                seen['ib_account in the file beside IB_ACCOUNT'] += 1
            if account == '' and document.get('ib_account'):
                seen['ib_account in the file and no account for the mode'] += 1
            if not env.get('IB_SERVER_PORT') and f'ib_{mode}_port' in document and stated(f'ib_{mode}_port') is None:
                seen['own port with no value'] += 1

        count()
        total = seen['paper'] + seen['live']
        assert total >= 500, seen
        assert min(seen['paper'], seen['live']) >= 0.35 * total, seen
        for shape in ('own account missing beside the other', 'ib_account in the file beside IB_ACCOUNT',
                      'ib_account in the file and no account for the mode', 'own port with no value'):
            assert seen[shape] >= 0.02 * total, (shape, seen)


@pytest.fixture(scope='module')
def scratch_yaml(tmp_path_factory):
    return tmp_path_factory.mktemp('differential') / 'trader.yaml'


class TestTheFunctionAndFromYamlNeverDisagree:
    @given(case=st.one_of(a_file_and_environment_that_resolve(), ANY_FILE_AND_ENVIRONMENT))
    # Tried in every run, not only when they are drawn: inputs on which a wrong rule makes a
    # contract of resolve_identity fire. On the first this property was seen to pass in review.
    @example(case=({'trading_mode': 'paper', 'ib_paper_account': 'DU111'}, {'IB_ACCOUNT': ' U888 '}))
    @example(case=({'trading_mode': 'live', 'ib_live_account': 'U999'}, {'IB_ACCOUNT': ' '}))
    @example(case=({'trading_mode': 'paper', 'ib_paper_account': ' DU111 '}, {}))
    @example(case=({'trading_mode': 'live', 'ib_paper_account': 'DU111'}, {'TRADING_MODE': '\t'}))
    @_always_tried
    @_always_tried_since_14b
    @settings(max_examples=400, deadline=None)
    def test_for_any_file_and_environment(self, scratch_yaml, case):
        """For ALL documents and environments over the keys the rule reads - half of them
        drawn so that they resolve, in either mode, half from every value the keys can hold:
        from_yaml on the file and resolve_identity on its parsed mapping give the same four
        values or raise the same exception with the same message - and so do the Container's
        write-back and the rule as it was written inline before the extraction (asked, since
        owner decision 14b, with ``paper`` in the file where nothing names a mode).

        Also what the moved lines used to say in so many words: with no IB_ACCOUNT /
        IB_SERVER_PORT, the active account and port are the typed config's OWN per-mode
        fields (so the loop that fills those and the function cannot read a key differently).

        A contract that fires on any side is neither an answer nor a refusal: it is not
        caught here and fails the property (``_outcome``).
        """
        document, env = case
        scratch_yaml.write_text(yaml.safe_dump(document))
        parsed = yaml.safe_load(scratch_yaml.read_text()) or {}
        with pytest.MonkeyPatch.context() as patch:
            for name in CONFIGURATION_ENVIRONMENT:
                patch.delenv(name, raising=False)
            for name, value in env.items():
                patch.setenv(name, value)

            expected = _outcome(lambda: tuple(resolve_identity(parsed, env)))
            assert _outcome(lambda: the_rule_since_decision_14b(parsed, env)) == expected
            config = _outcome(lambda: MMRConfig.from_yaml(str(scratch_yaml)))
            if isinstance(config, MMRConfig):
                assert typed_fields(config) == expected
                if not env.get('IB_ACCOUNT'):
                    assert config.ib.account == (config.ib.paper_account if config.paper_trading else config.ib.live_account)
                if not env.get('IB_SERVER_PORT'):
                    assert config.ib.server_port == (config.ib.paper_port if config.paper_trading else config.ib.live_port)
            else:
                assert config == expected
            assert _outcome(lambda: written_back(Container(str(scratch_yaml)))) == expected

    def test_a_violated_contract_is_not_an_answer_the_comparison_accepts(self):
        """The property above is only as good as this: what it compares are answers and
        refusals, and a contract that fires is neither."""
        def violated():
            raise deal.PostContractError('a non-empty IB_ACCOUNT is the account, whatever the mode')

        with pytest.raises(deal.ContractError):
            _outcome(violated)
        assert _outcome(lambda: int('abc')) == ('ValueError', "invalid literal for int() with base 10: 'abc'")
        assert _outcome(lambda: int([4003])) == (
            'TypeError', "int() argument must be a string, a bytes-like object or a real number, not 'list'")
        assert _outcome(lambda: int(float('inf'))) == ('OverflowError', 'cannot convert float infinity to integer')


def typed_fields(config: MMRConfig) -> tuple:
    return (config.trading_mode, config.ib.account, config.ib.server_port, config.paper_trading)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 10. A mode that nothing names is paper (owner decision 14b, 2026-12-13) - through the real stack
# ═════════════════════════════════════════════════════════════════════════════════════════════
# Until this decision a trader.yaml with no value for `trading_mode`, read by a process with no
# TRADING_MODE, selected the LIVE account and the live port (BUG-87): real money by omission.
# The three rules of the decision, each through the real from_yaml, Container, Trader and
# StrategyRuntime - the way the two services are built:
#
#   1. nothing names a mode (no line, the key with no value, `~`, `null`): mode paper - the
#      paper account (`ib_paper_account`, or a non-empty IB_ACCOUNT), the paper port, flag True;
#   2. a mode that IS stated is read exactly as before: the variable beats the file, any word
#      other than paper or live refuses, and an EMPTY TRADING_MODE still refuses;
#   3. nothing else of the identity moves: IB_ACCOUNT and IB_SERVER_PORT still replace what
#      the mode chose - and the trader's pin is then what refuses a live account under paper.

NOTHING_NAMES_A_MODE = {
    'no line': '',
    'the key with no value': 'trading_mode:\n',
    'a tilde': 'trading_mode: ~\n',
    'null': 'trading_mode: null\n',
    'Null, and a comment': 'trading_mode: Null   # set by hand\n',
}


class TestAModeThatNothingNamesIsPaper:
    @pytest.mark.parametrize('lines', list(NOTHING_NAMES_A_MODE.values()), ids=list(NOTHING_NAMES_A_MODE))
    def test_every_process_resolves_the_paper_account_the_paper_port_and_the_paper_flag(self, stack, lines):
        """Rule 1. The file configures BOTH accounts and both ports; no variable is set."""
        path = stack.write('trader.yaml', lines)
        assert yaml.safe_load(Path(path).read_text()).get('trading_mode') is None      # the file names none
        config = MMRConfig.from_yaml(path)
        assert typed_fields(config) == ('paper', PAPER_ACCOUNT, PAPER_PORT, True)
        container = Container(path)
        assert written_back(container) == typed(container) == ('paper', PAPER_ACCOUNT, PAPER_PORT, True)
        trader = stack.trader(container)
        assert (trader.ib_account, trader.ib_server_port, trader.paper_trading) == (PAPER_ACCOUNT, PAPER_PORT, True)
        trader._assert_account_pinned([PAPER_ACCOUNT, LIVE_ACCOUNT])            # starts, on the paper account
        runtime = stack.runtime(container)
        assert (runtime.paper_trading, runtime.trading_mode, runtime.ib_server_port) == (True, 'paper', PAPER_PORT)

    @pytest.mark.parametrize('lines', list(NOTHING_NAMES_A_MODE.values()), ids=list(NOTHING_NAMES_A_MODE))
    def test_a_file_with_only_the_live_account_gets_no_account_and_the_trader_does_not_start(self, stack, lines):
        """Rule 1, where it newly REFUSES: only `ib_live_account` is filled in. It started on
        that account (live, port 7496) until the decision; now the mode is paper, the paper
        mode has no account, and the real pin refuses - against a gateway that manages it."""
        path = stack.write('trader.yaml', lines + f'ib_live_account: {LIVE_ACCOUNT}\n',
                           base=_without_the_accounts_and_ports())
        container = Container(path)
        assert written_back(container) == ('paper', '', DEFAULT_PAPER, True)
        trader = stack.trader(container)
        assert (trader.ib_account, trader.paper_trading) == ('', True)
        with pytest.raises(AccountNotPinnedError, match='no ib_account configured'):
            trader._assert_account_pinned([LIVE_ACCOUNT])

    @pytest.mark.parametrize('lines', list(NOTHING_NAMES_A_MODE.values()), ids=list(NOTHING_NAMES_A_MODE))
    @pytest.mark.parametrize('port', [None, '4003'])
    def test_a_live_ib_account_is_still_the_account_and_the_real_pin_refuses_to_start_on_it(self, stack, lines, port):
        """Rule 3, and the other start that is newly refused: IB_ACCOUNT (and IB_SERVER_PORT)
        still replace what the mode chose, compared with nothing - so the Trader holds the
        live id under the paper flag, and its pin refuses where, until the decision, the
        service started LIVE on that account."""
        path = stack.write('trader.yaml', lines)
        stack.env(IB_ACCOUNT='U888', IB_SERVER_PORT=port)
        container = Container(path)
        assert written_back(container) == ('paper', 'U888', int(port) if port else PAPER_PORT, True)
        trader = stack.trader(container)
        assert (trader.ib_account, trader.paper_trading) == ('U888', True)
        with pytest.raises(AccountNotPinnedError, match='trading_mode is "paper" but ib_account "U888" looks live'):
            trader._assert_account_pinned(['U888'])

    @pytest.mark.parametrize('lines', list(NOTHING_NAMES_A_MODE.values()), ids=list(NOTHING_NAMES_A_MODE))
    def test_a_paper_ib_account_and_port_replace_the_files_and_the_trader_starts_on_them(self, stack, lines):
        """Rule 3, the start that is newly PERMITTED: with a D id in IB_ACCOUNT such a file
        resolved live and the pin refused it; now it is a paper trader on that paper account."""
        path = stack.write('trader.yaml', lines)
        stack.env(IB_ACCOUNT='DU222', IB_SERVER_PORT='4004')
        container = Container(path)
        assert written_back(container) == ('paper', 'DU222', 4004, True)
        trader = stack.trader(container)
        assert (trader.ib_account, trader.ib_server_port, trader.paper_trading) == ('DU222', 4004, True)
        trader._assert_account_pinned(['DU222'])

    @pytest.mark.parametrize('lines', list(NOTHING_NAMES_A_MODE.values()), ids=list(NOTHING_NAMES_A_MODE))
    @pytest.mark.parametrize('stated, expected', [
        ('live', ('live', LIVE_ACCOUNT, LIVE_PORT, False)),
        (' LIVE ', ('live', LIVE_ACCOUNT, LIVE_PORT, False)),
        ('paper', ('paper', PAPER_ACCOUNT, PAPER_PORT, True)),
        ('', ValueError), (' ', ValueError), ('papr', ValueError), ('null', ValueError), ('~', ValueError),
    ])
    def test_a_mode_the_variable_states_is_read_as_it_always_was_and_an_empty_one_still_refuses(
            self, stack, lines, stated, expected):
        """Rule 2. The default is for a mode that NOTHING names. TRADING_MODE set is a
        statement: `live` is live over such a file, and an empty or blank variable, a word
        that is no mode, and the WORDS `null` and `~` (text in a variable, not a YAML null)
        refuse to start - none of them falls back to paper."""
        path = stack.write('trader.yaml', lines)
        stack.env(TRADING_MODE=stated)
        if isinstance(expected, tuple):
            assert typed_fields(MMRConfig.from_yaml(path)) == written_back(Container(path)) == expected
        else:
            for build in (MMRConfig.from_yaml, Container):
                with pytest.raises(ValueError) as refusal:
                    build(path)
                assert str(refusal.value) == (f"trading_mode must be 'paper' or 'live', got {stated!r} — "
                                              "refusing to guess which account to trade")

    @pytest.mark.parametrize('lines, expected', [
        ('trading_mode: live\n', ('live', LIVE_ACCOUNT, LIVE_PORT, False)),
        ('trading_mode: LIVE\n', ('live', LIVE_ACCOUNT, LIVE_PORT, False)),
        ('trading_mode: paper\n', ('paper', PAPER_ACCOUNT, PAPER_PORT, True)),
        ('trading_mode: ""\n', ValueError), ('trading_mode: "null"\n', ValueError), ('trading_mode: "~"\n', ValueError),
        ('trading_mode: false\n', ValueError), ('trading_mode: papr\n', ValueError),
    ])
    def test_a_mode_the_file_states_is_read_as_it_always_was(self, stack, lines, expected):
        """Rule 2, for the file: a word is a statement - `live` is live, and an EMPTY text,
        the quoted words "null" and "~", a YAML false and a misspelling all refuse. Only a
        key with NO VALUE is "nothing names a mode"."""
        path = stack.write('trader.yaml', lines)
        if isinstance(expected, tuple):
            assert typed_fields(MMRConfig.from_yaml(path)) == written_back(Container(path)) == expected
        else:
            for build in (MMRConfig.from_yaml, Container):
                with pytest.raises(ValueError, match="trading_mode must be 'paper' or 'live'"):
                    build(path)
