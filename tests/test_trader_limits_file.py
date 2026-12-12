"""The Trader's risk limits come from the trader.yaml its Container read.

WHY THIS FILE EXISTS (BUG-89, the service's half)

    ``Trader.connect()`` built the risk gate from ``RiskLimits.load()`` - no path - and with no
    path the loader picks a file by itself: TRADER_CONFIG, else ~/.config/mmr/trader.yaml. The
    Container picks ITS file differently: TRADER_CONFIG, else the path it was handed, which is
    what ``--config`` becomes. So ``python -m trader.trader_service --config X`` with no
    TRADER_CONFIG took its account, ports and policy keys from X and its risk limits from the
    default file (or, when that file does not exist, from the code defaults).

    The statement is pinned in tests/test_trader_connect_composition.py
    (``test_the_limits_are_those_of_the_file_the_service_was_started_with``, through
    ``trader_service.main --config``). This is the table around it.

WHAT IS STATED

    * The Container says which file it read: ``config()['trader_config']`` is that path -
      the one it was handed, the default one, or TRADER_CONFIG's when that variable is set
      (an EMPTY variable is not a path) - and a ``trader_config:`` key in the YAML itself
      cannot name another file.
    * A Trader resolved by a Container holds that path, and its ``connect()`` builds the gate
      from that file's ``risk_limits`` - in every way a service is started - and says so.
      A file with no such section gives the code defaults, not another file's limits.
    * A Trader that was not told its file (built by hand, or by a fixture) loads the limits
      as every Trader did before: by the loader's own rule.
    * ``trading_runtime.py`` asks for the limits in one place, and names the file there.

    What an exit sends to the broker does not depend on any of this:
    tests/test_limits_file_exit_safety.py.

HOW

    ``connect()`` runs for real on tests/trader_connect_harness.py: the real Container and
    constructor, the real gate and limits loader, a scripted gateway in place of the socket.
"""
import ast
import inspect
import logging
import pathlib
import sys

import pytest

# Imported HERE - at collection - and not first inside a test. The trader's logging set-up
# re-applies its whole configuration the first time each of its modules is imported, and that
# replaces the root logger's handlers, pytest's capture handler among them. These four are first
# imported while a Trader is built and connected: a test that reads the log then heard nothing
# when it was the first of its process to start a service - selected alone, or under -k - and
# passed in its file (tests/test_reconnect_harness_alone.py is the same finding).
import trader.data.proposal_expiry  # noqa: F401
import trader.trading.execution_replay  # noqa: F401
import trader.trading.order_lifecycle  # noqa: F401
import trader.trading.trading_filter  # noqa: F401
from trader.container import Container
from trader.trading.risk_gate import RiskLimits
from trader.trading.trading_runtime import Trader
from trader_connect_harness import LIVE_ACCOUNT, MAX_DAILY_LOSS, OTHER_PAPER_ACCOUNT, PAPER_ACCOUNT, Stage

RUNTIME = pathlib.Path(__file__).resolve().parents[1] / 'trader' / 'trading' / 'trading_runtime.py'
THIRD_PAPER_ACCOUNT = 'DU333'
# What each file of a test states as max_open_orders. None is the code default (15), and no two
# are alike: a limit read from the wrong file cannot be right by coincidence.
AT_THE_DEFAULT_PATH, CHOSEN, BY_ENVIRONMENT = 99, 5, 11
CODE_DEFAULT = RiskLimits().max_open_orders


@pytest.fixture
def stage(tmp_path, monkeypatch):
    stage = Stage(tmp_path, monkeypatch)
    yield stage
    stage.close()


class Files:
    """Three trader.yaml files that differ in their paper account, their stores and their
    limits: the one at the default path, one a ``--config`` names, one TRADER_CONFIG names."""

    def __init__(self, stage: Stage):
        self.default = stage.write_config(max_open_orders=AT_THE_DEFAULT_PATH, stores='default')
        self.chosen = stage.write_config(path=stage.tmp_path / 'chosen.yaml', paper=OTHER_PAPER_ACCOUNT,
                                         max_open_orders=CHOSEN, stores='chosen')
        self.by_environment = stage.write_config(path=stage.tmp_path / 'by_environment.yaml', paper=THIRD_PAPER_ACCOUNT,
                                                 max_open_orders=BY_ENVIRONMENT, stores='by_environment')


def resolved(stage, path='', **arguments) -> tuple:
    """(container, trader) as ``trader_service.main`` makes them for ``--config path``."""
    stage.start_loop()
    container = Container(path) if path else Container()
    return container, container.resolve(Trader, simulation=False, **arguments)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The Container says which file it read
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestTheContainerSaysWhichFileItRead:
    def test_the_configuration_holds_the_path_it_was_handed(self, stage):
        files = Files(stage)
        container = Container(files.chosen)
        assert container.config()['trader_config'] == container.config_file == files.chosen
        assert container.config()['ib_account'] == OTHER_PAPER_ACCOUNT            # and that IS the file it read

    def test_handed_no_path_it_holds_the_default_one(self, stage):
        files = Files(stage)
        container = Container()
        assert container.config()['trader_config'] == container.config_file == files.default == str(stage.config_path)

    def test_with_trader_config_set_the_container_and_the_trader_both_hold_that_file(self, stage, monkeypatch):
        """TRADER_CONFIG beats a path handed to the Container (tests/test_identity_precedence.py
        pins that). The Trader's parameter is filled from the same variable: one file."""
        files = Files(stage)
        monkeypatch.setenv('TRADER_CONFIG', files.by_environment)
        container, trader = resolved(stage, files.chosen)
        assert container.config_file == files.by_environment
        assert container.config()['trader_config'] == files.by_environment
        assert trader.trader_config == files.by_environment and trader.ib_account == THIRD_PAPER_ACCOUNT

    def test_an_empty_trader_config_is_not_a_path(self, stage, monkeypatch):
        files = Files(stage)
        monkeypatch.setenv('TRADER_CONFIG', '')
        container, trader = resolved(stage, files.chosen)
        assert container.config()['trader_config'] == files.chosen
        assert trader.trader_config == files.chosen and trader.ib_account == OTHER_PAPER_ACCOUNT

    @pytest.mark.parametrize('written', ['/elsewhere/trader.yaml', '', '~'], ids=['a path', 'an empty value', 'no value'])
    def test_a_key_of_that_name_in_the_yaml_cannot_name_another_file(self, stage, written):
        stage.write_config(max_open_orders=AT_THE_DEFAULT_PATH, stores='default')
        chosen = stage.write_config(path=stage.tmp_path / 'chosen.yaml', paper=OTHER_PAPER_ACCOUNT,
                                    max_open_orders=CHOSEN, stores='chosen', extra=f'trader_config: {written}\n')
        container, trader = resolved(stage, chosen)
        assert container.config()['trader_config'] == chosen
        assert trader.trader_config == chosen

    def test_a_relative_path_is_held_as_it_was_handed_and_names_the_file_that_was_read(self, stage, monkeypatch):
        files = Files(stage)
        monkeypatch.chdir(stage.tmp_path)
        container, trader = resolved(stage, 'chosen.yaml')
        assert container.config()['trader_config'] == trader.trader_config == 'chosen.yaml'
        assert pathlib.Path(trader.trader_config).samefile(files.chosen)
        assert RiskLimits.load(trader.trader_config).max_open_orders == CHOSEN


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The Trader is told its file
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestTheTraderIsToldItsFile:
    def test_the_file_is_the_last_keyword_of_the_constructor_and_none_is_named_by_default(self):
        """Last, with a default: every caller that builds a Trader by position or by the
        keywords it knew keeps working. Its upper-cased name is the variable the Container
        chooses its own file by, so no new override appears."""
        *_, last = inspect.signature(Trader.__init__).parameters.values()
        assert (last.name, last.default, last.annotation) == ('trader_config', '', str)
        assert last.name.upper() == 'TRADER_CONFIG'

    @pytest.mark.parametrize('how', ['a path handed to the Container', 'the default path'])
    def test_a_trader_resolved_by_a_container_holds_the_file_that_container_read(self, stage, how):
        files = Files(stage)
        path = files.chosen if how == 'a path handed to the Container' else ''
        container, trader = resolved(stage, path)
        assert trader.trader_config == container.config_file == (path or files.default)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# connect(): the gate judges with that file's limits
# ═════════════════════════════════════════════════════════════════════════════════════════════

# How a service is started -> (the path handed to the Container, TRADER_CONFIG, the file whose
# account AND limits it must then have). None: not handed / not set.
STARTS = {
    'no --config, nothing exported': (None, None, 'default'),
    '--config, nothing exported': ('chosen', None, 'chosen'),
    'TRADER_CONFIG exported, no --config (the container, a host that exports it)': (None, 'by_environment', 'by_environment'),
    'TRADER_CONFIG exported and a --config beside it': ('chosen', 'by_environment', 'by_environment'),
    'an empty TRADER_CONFIG and a --config': ('chosen', '', 'chosen'),
    'TRADER_CONFIG names the default file, --config another': ('chosen', 'default', 'default'),
}
ACCOUNT_OF = {'default': PAPER_ACCOUNT, 'chosen': OTHER_PAPER_ACCOUNT, 'by_environment': THIRD_PAPER_ACCOUNT}
LIMIT_OF = {'default': AT_THE_DEFAULT_PATH, 'chosen': CHOSEN, 'by_environment': BY_ENVIRONMENT}


def started(stage, files, handed, exported, **arguments):
    """A Trader started that way, connected for real."""
    if exported is not None:
        stage.monkeypatch.setenv('TRADER_CONFIG', getattr(files, exported, exported))
    stage.gateway.managed = (PAPER_ACCOUNT, OTHER_PAPER_ACCOUNT, THIRD_PAPER_ACCOUNT)      # one login, three accounts
    _, trader = resolved(stage, getattr(files, handed) if handed else '', **arguments)
    trader.connect()
    return trader


def assert_the_log_was_heard(caplog) -> None:
    """What a test that reads the log rests on: pytest's capture handler is still on the root
    logger. If a trader module was first imported inside the test it is gone, and "nothing was
    said" would be read from a log nobody was listening to."""
    assert caplog.handler in logging.getLogger().handlers, (
        'the capture handler was replaced during this test: a trader module was first imported inside it - '
        'import it at the top of this file')


class TestTheGateJudgesWithTheLimitsOfTheFileTheServiceWasStartedWith:
    @pytest.mark.parametrize('start', list(STARTS))
    def test_the_account_and_the_limits_are_one_files(self, stage, start):
        handed, exported, expected = STARTS[start]
        files = Files(stage)
        trader = started(stage, files, handed, exported)
        limits = trader.risk_gate.limits
        assert trader.trader_config == getattr(files, expected)
        assert (trader.ib_account, limits.max_open_orders) == (ACCOUNT_OF[expected], LIMIT_OF[expected])
        assert limits.max_daily_loss == MAX_DAILY_LOSS

    def test_a_chosen_file_that_states_no_limits_gives_the_code_defaults_not_another_files(self, stage):
        """The file a service is started with has no ``risk_limits`` section: the limits are
        the code defaults. They used to be whatever the file at the default path stated."""
        files = Files(stage)
        text = pathlib.Path(files.chosen).read_text()
        assert 'risk_limits:' in text
        pathlib.Path(files.chosen).write_text(text[:text.index('risk_limits:')] + 'trading_mode: paper\n')
        trader = started(stage, files, 'chosen', None)
        assert trader.ib_account == OTHER_PAPER_ACCOUNT and trader.risk_gate.limits == RiskLimits()
        assert CODE_DEFAULT not in (AT_THE_DEFAULT_PATH, CHOSEN, BY_ENVIRONMENT)

    def test_a_chosen_file_in_live_mode_has_its_own_limits_too(self, stage):
        files = Files(stage)
        chosen = stage.write_config(path=stage.tmp_path / 'chosen.yaml', mode='live', max_open_orders=CHOSEN,
                                    stores='chosen')
        stage.gateway.managed = (LIVE_ACCOUNT,)
        _, trader = resolved(stage, chosen)
        trader.connect()
        assert (trader.ib_account, trader.paper_trading) == (LIVE_ACCOUNT, False)
        assert trader.risk_gate.limits.max_open_orders == CHOSEN and files.default != chosen

    @pytest.mark.parametrize('start', ['--config, nothing exported', 'no --config, nothing exported'])
    def test_connect_says_which_file_the_limits_are_from(self, stage, caplog, start):
        handed, exported, expected = STARTS[start]
        files = Files(stage)
        with caplog.at_level(logging.INFO):
            started(stage, files, handed, exported)
        assert_the_log_was_heard(caplog)
        said = [record.getMessage() for record in caplog.records if record.getMessage().startswith('risk limits: ')]
        assert said == [f'risk limits: the risk_limits of {getattr(files, expected)} '
                        '(code defaults for what it does not state)']


class TestATraderThatWasNotToldItsFile:
    """Built by hand or by a fixture (``object.__new__``), a Trader has no file to name. Its
    limits are loaded as every Trader's were before: TRADER_CONFIG, else the default path."""

    @pytest.mark.parametrize('how', ['an empty path', 'no attribute at all'])
    @pytest.mark.parametrize('exported, expected', [(None, 'default'), ('by_environment', 'by_environment')],
                             ids=['nothing exported', 'TRADER_CONFIG exported'])
    def test_its_limits_are_loaded_by_the_loaders_own_rule(self, stage, caplog, how, exported, expected):
        files = Files(stage)
        if exported is not None:
            stage.monkeypatch.setenv('TRADER_CONFIG', getattr(files, exported))
        stage.gateway.managed = (PAPER_ACCOUNT, OTHER_PAPER_ACCOUNT, THIRD_PAPER_ACCOUNT)
        _, trader = resolved(stage, files.chosen, trader_config='')
        if how == 'no attribute at all':
            del trader.trader_config
        with caplog.at_level(logging.INFO):
            trader.connect()
        assert_the_log_was_heard(caplog)
        assert trader.risk_gate.limits.max_open_orders == LIMIT_OF[expected] == RiskLimits.load().max_open_orders
        assert 'risk limits: the risk_limits of the default trader.yaml (TRADER_CONFIG, else ~/.config/mmr)' in caplog.text


class TestStartingAServiceImportsNothingOfTheTraderForTheFirstTime:
    def test_so_a_test_that_reads_the_log_does_not_depend_on_what_ran_before_it(self, stage):
        """The imports at the top of this file are the whole list. When this is the first test
        of its process to start a service it is the check; later it holds trivially."""
        files = Files(stage)
        before, handlers = set(sys.modules), list(logging.getLogger().handlers)
        started(stage, files, 'chosen', None)
        assert sorted(name for name in set(sys.modules) - before if name.startswith('trader')) == []
        assert logging.getLogger().handlers == handlers


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The one place the limits are asked for
# ═════════════════════════════════════════════════════════════════════════════════════════════

def _dotted(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return f'{_dotted(node.value)}.{node.attr}'
    return ''


def _limit_loads(tree: ast.AST) -> list:
    return [node for node in ast.walk(tree) if isinstance(node, ast.Call) and _dotted(node.func).endswith('RiskLimits.load')]


class TestTheLimitsAreNeverAskedForWithoutNamingAFile:
    TREE = ast.parse(RUNTIME.read_text())

    def test_trading_runtime_holds_no_limits_load_without_an_argument(self):
        """``RiskLimits.load()`` picks a file by itself. In the module that builds the
        service's gate, every call names one."""
        loads = _limit_loads(self.TREE)
        assert loads, 'trading_runtime.py no longer loads the risk limits: this pin holds nothing'
        assert [(call.lineno, len(call.args) + len(call.keywords)) for call in loads if not (call.args or call.keywords)] == []

    def test_the_gate_is_built_once_in_connect_from_the_file_the_trader_was_given(self):
        (trader,) = [node for node in self.TREE.body if isinstance(node, ast.ClassDef) and node.name == 'Trader']
        (connect,) = [node for node in trader.body if isinstance(node, ast.FunctionDef) and node.name == 'connect']
        in_connect = _limit_loads(connect)
        assert len(in_connect) == len(_limit_loads(self.TREE)) == 1
        (argument,) = in_connect[0].args
        assert 'trader_config' in ast.dump(argument)                    # the Trader's own file, not a constant

    def test_the_pin_sees_a_load_with_no_argument(self):
        """The pin's own premise: it finds such a call when there is one."""
        tree = ast.parse('class Trader:\n    def connect(self):\n        self.risk_gate = RiskGate(RiskLimits.load(), store)\n')
        (load,) = _limit_loads(tree)
        assert not (load.args or load.keywords)
