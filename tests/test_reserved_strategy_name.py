"""A strategy named like the operator cannot be armed (BUG-254).

Working orders are grouped by owner (``TradeExecutioner._owner_class``): an
order labelled blank, ``global``, ``proposal`` or ``manual`` is the
OPERATOR's, and so is one labelled ``operator``; every other label is its own
group. An order may cancel working exits of its own group to make room for
itself, and no others. A strategy's orders carry the strategy's NAME as their
label. So an auto-executing strategy that is itself named ``global``,
``proposal``, ``manual`` or ``operator`` would trade as the operator: its exit
could cancel the operator's stop, and the operator's close could cancel its
stop. Names were checked for "not empty" and "unique", nothing more.

Now neither door ARMS such a name:

  * ``StrategyRuntime.load_strategy`` (the authoritative one: the YAML can be
    edited by hand) loads the strategy DISARMED - ``auto_execute`` stripped, as
    for a strategy the gauntlet refuses - with one ERROR that names the reason;
  * ``mmr strategies deploy NAME --auto-execute`` is refused and writes nothing.

What is not changed, and is held here as controls: such a name that does NOT
ask to auto-execute loads and deploys as before (the shipped template's no-op
``global`` strategy is one); a name that merely resembles one (``Global``,
``globals``, `` global``) is its own owner group, because the owner is the
label as written, and is armed as before. What a disarmed strategy still does
for a holding it has - every exit - is in
tests/test_reserved_strategy_name_exits.py.
"""
import argparse
import logging as stdlib_logging
from pathlib import Path

import pytest
import yaml

import trader.mmr_cli as cli
import trader.strategy.strategy_runtime as strategy_runtime
from trader.data.backtest_store import compute_strategy_hash
from trader.data.gauntlet_store import GauntletRecord, GauntletStore
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.executioner import TradeExecutioner
from trader.trading.strategy import StrategyState

RESERVED = ['global', 'proposal', 'manual', 'operator']
# Their own owner group, each of them: the owner class is the label as written.
LOOKALIKES = ['Global', 'GLOBAL', ' global', 'global ', 'globals', 'my_global', 'operators', 'manual_orb', 'alpha']

_SOURCE = """
from trader.trading.strategy import Strategy

class V1(Strategy):
    def on_prices(self, prices):
        return None
"""


def _runtime(tmp_path, database) -> StrategyRuntime:
    """Minimally wired, the idiom of tests/test_gauntlet.py."""
    runtime = StrategyRuntime.__new__(StrategyRuntime)
    runtime.strategies_directory = str(tmp_path / 'strategies')
    runtime.strategy_config_file = str(tmp_path / 'strategy_runtime.yaml')
    runtime.strategy_implementations = []
    runtime.strategies = {}
    runtime.streams = {}
    runtime.storage = None  # type: ignore
    runtime.universe_accessor = None  # type: ignore
    runtime._config_mtime = 0.0
    runtime.trader_client = None  # type: ignore
    runtime.paper_trading = True
    runtime.duckdb_path = database
    return runtime


def _module(tmp_path, database, with_pass=True) -> Path:
    """A strategy source, and (unless told otherwise) the gauntlet PASS for it:
    what is refused below is the NAME, not a strategy the gauntlet has not seen."""
    directory = tmp_path / 'strategies'
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / 'source.py'
    path.write_text(_SOURCE)
    if with_pass:
        GauntletStore(database).record(GauntletRecord(
            strategy_name='V1', module_path=str(path), class_name='V1',
            code_hash=compute_strategy_hash(str(path)), verdict='PASS',
            checks={'s1_imports': {'status': 'pass'}}))
    return path


def _load(runtime, module, name, auto_execute=True):
    runtime.load_strategy(
        name=name, bar_size_str='1 min', conids=[1], universe=None, historical_days_prior=0,
        module=str(module), class_name='V1', description='', auto_execute=auto_execute)
    return runtime.get_strategy(name)


def _errors(caplog):
    return [record.getMessage() for record in caplog.records if record.levelno >= stdlib_logging.ERROR]


def _warnings_and_errors(caplog):
    return [record.getMessage() for record in caplog.records if record.levelno >= stdlib_logging.WARNING]


@pytest.fixture(autouse=True)
def _environment(monkeypatch):
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)


# ---------------------------------------------------------------------------
# The rule, and the grouping it is about
# ---------------------------------------------------------------------------

class TestTheNamesAreTheOperatorsOwnerLabels:
    def test_the_reserved_names_are_exactly_the_labels_the_executioner_files_under_the_operator(self):
        """One list in the runtime, one in the executioner: a label added to the
        operator's group there has to be refused as a strategy name here."""
        labels = {label for label in TradeExecutioner._OPERATOR_OWNERS if label}
        assert strategy_runtime.OPERATOR_OWNER_NAMES == labels | {'operator'} == set(RESERVED)

    @pytest.mark.parametrize('name', RESERVED)
    def test_an_order_of_a_strategy_with_such_a_name_is_in_the_operators_group(self, name):
        """The defect itself: the label such a strategy's order carries - bare,
        and as the broker reference with the intent id appended - is filed
        with the operator's own orders."""
        assert TradeExecutioner._owner_class(name) == 'operator'
        assert TradeExecutioner._owner_class(f'{name}|mmr:0123abcd') == 'operator'
        assert TradeExecutioner._owner_class('') == 'operator'      # the operator's blank label, for comparison
        assert strategy_runtime.named_like_the_operator(name) is True

    @pytest.mark.parametrize('name', LOOKALIKES)
    def test_a_name_that_only_resembles_one_is_its_own_group_and_is_not_reserved(self, name):
        assert TradeExecutioner._owner_class(name) == name
        assert strategy_runtime.named_like_the_operator(name) is False

    @pytest.mark.parametrize('name', [None, 7, 4.5, ('global',), ['global'], {'global'}])
    def test_a_name_that_is_not_text_is_not_one_of_them_and_does_not_raise(self, name):
        assert strategy_runtime.named_like_the_operator(name) is False


# ---------------------------------------------------------------------------
# The loader
# ---------------------------------------------------------------------------

class TestTheLoaderDoesNotArmIt:
    @pytest.mark.parametrize('name', RESERVED)
    def test_it_is_loaded_disarmed_with_an_error_that_names_the_reason(self, tmp_path, tmp_duckdb_path, caplog, name):
        runtime = _runtime(tmp_path, tmp_duckdb_path)
        module = _module(tmp_path, tmp_duckdb_path)

        with caplog.at_level(stdlib_logging.DEBUG):
            strategy = _load(runtime, module, name)

        assert strategy is not None, 'it is LOADED: a holding it has is still managed and exited'
        assert strategy.ctx.auto_execute is False
        said, = _errors(caplog)
        assert f'strategy {name!r}' in said and 'DISARMED' in said
        assert "operator's" in said and 'global, manual, operator, proposal' in said
        assert 'cancel' in said and 'stop' in said, 'the reason: the two could cancel each other\'s stops'

    @pytest.mark.parametrize('name', RESERVED)
    def test_enabled_it_runs_and_still_may_not_open(self, tmp_path, tmp_duckdb_path, name):
        runtime = _runtime(tmp_path, tmp_duckdb_path)
        strategy = _load(runtime, _module(tmp_path, tmp_duckdb_path), name)

        assert runtime.enable_strategy(name) == StrategyState.RUNNING
        assert strategy.ctx.auto_execute is False
        assert runtime._opening_authorized(name, strategy.ctx.deployment_generation) is False

    def test_the_gauntlet_is_not_asked_about_a_name_that_is_not_armed(self, tmp_path, tmp_duckdb_path, caplog):
        """With no PASS and the gate in warn-only mode the loader used to say
        'arming anyway'. For this name nothing is armed, so it does not say it."""
        runtime = _runtime(tmp_path, tmp_duckdb_path)
        module = _module(tmp_path, tmp_duckdb_path, with_pass=False)

        with caplog.at_level(stdlib_logging.DEBUG):
            strategy = _load(runtime, module, 'global')

        assert strategy.ctx.auto_execute is False
        assert 'arming anyway' not in caplog.text and 'gauntlet' not in caplog.text

    def test_control_the_same_source_under_another_name_says_arming_anyway(self, tmp_path, tmp_duckdb_path, caplog):
        runtime = _runtime(tmp_path, tmp_duckdb_path)
        module = _module(tmp_path, tmp_duckdb_path, with_pass=False)

        with caplog.at_level(stdlib_logging.DEBUG):
            strategy = _load(runtime, module, 'alpha')

        assert strategy.ctx.auto_execute is True and 'arming anyway' in caplog.text

    def test_an_edit_of_a_running_entry_to_auto_execute_disarms_it_as_well(self, tmp_path, tmp_duckdb_path, caplog):
        """The YAML can be edited by hand: `auto_execute: true` added to a
        loaded entry is a new load, and that load does not arm it either."""
        runtime = _runtime(tmp_path, tmp_duckdb_path)
        module = _module(tmp_path, tmp_duckdb_path)
        assert _load(runtime, module, 'manual', auto_execute=False).ctx.auto_execute is False

        with caplog.at_level(stdlib_logging.ERROR):
            reloaded = _load(runtime, module, 'manual', auto_execute=True)

        assert reloaded.ctx.auto_execute is False and len(_errors(caplog)) == 1
        assert [strategy.name for strategy in runtime.strategy_implementations] == ['manual']


class TestWhatTheLoaderLeavesAsItWas:
    @pytest.mark.parametrize('name', RESERVED)
    def test_such_a_name_that_does_not_auto_execute_loads_without_a_word(self, tmp_path, tmp_duckdb_path, caplog,
                                                                         name):
        runtime = _runtime(tmp_path, tmp_duckdb_path)
        module = _module(tmp_path, tmp_duckdb_path)

        with caplog.at_level(stdlib_logging.WARNING):
            strategy = _load(runtime, module, name, auto_execute=False)

        assert strategy is not None and strategy.ctx.auto_execute is False
        assert _warnings_and_errors(caplog) == []
        assert runtime.enable_strategy(name) == StrategyState.RUNNING

    @pytest.mark.parametrize('name', LOOKALIKES)
    def test_a_name_that_only_resembles_one_is_armed_as_before(self, tmp_path, tmp_duckdb_path, caplog, name):
        runtime = _runtime(tmp_path, tmp_duckdb_path)
        module = _module(tmp_path, tmp_duckdb_path)

        with caplog.at_level(stdlib_logging.ERROR):
            strategy = _load(runtime, module, name)

        assert strategy.ctx.auto_execute is True and _errors(caplog) == []
        assert runtime.enable_strategy(name) == StrategyState.RUNNING
        assert runtime._opening_authorized(name, strategy.ctx.deployment_generation) is True

    def test_the_shipped_templates_global_strategy_still_loads(self, tmp_path, tmp_duckdb_path, caplog):
        """config_defaults/strategy_runtime.yaml has an entry named `global`: a
        no-op that subscribes to the portfolio. It does not auto-execute, and
        the service's own loader takes it as it always did."""
        root = Path(__file__).resolve().parent.parent
        template = yaml.safe_load((root / 'config_defaults' / 'strategy_runtime.yaml').read_text())
        entry, = [entry for entry in template['strategies'] if entry['name'] == 'global']
        assert not entry.get('auto_execute'), 'the shipped entry does not ask to auto-execute'
        assert not [e['name'] for e in template['strategies']
                    if e.get('auto_execute') and strategy_runtime.named_like_the_operator(e['name'])]

        runtime = _runtime(tmp_path, tmp_duckdb_path)
        runtime.strategies_directory = str(root / 'strategies')
        config = tmp_path / 'strategy_runtime.yaml'
        config.write_text(yaml.safe_dump({'strategies': [
            {**entry, 'module': str(root / 'strategies' / 'global.py')}]}))

        with caplog.at_level(stdlib_logging.WARNING):
            runtime.config_loader(str(config))

        loaded = runtime.get_strategy('global')
        assert loaded is not None and type(loaded).__name__ == 'Global'
        assert loaded.ctx.auto_execute is False and _warnings_and_errors(caplog) == []


# ---------------------------------------------------------------------------
# `mmr strategies deploy`
# ---------------------------------------------------------------------------

@pytest.fixture
def deploy(tmp_path, tmp_duckdb_path, monkeypatch):
    """``deploy(name, auto_execute)`` -> (what was said, the entries on disk)."""
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setattr(Path, 'home', lambda: tmp_path)
    monkeypatch.setattr(cli, '_gauntlet_db_path', lambda: tmp_duckdb_path)
    said = []
    monkeypatch.setattr(cli, 'print_status', lambda message, success=True: said.append((success, str(message))))
    module = _module(tmp_path, tmp_duckdb_path)

    def run(name, auto_execute, module_path=None):
        del said[:]
        cli._handle_strategy_deploy(argparse.Namespace(
            name=name, conids=None, universe=None, bar_size='1 min', days=90, paper_only=False,
            auto_execute=auto_execute, module=module_path or str(module), class_name='V1', params=None))
        config = tmp_path / '.config' / 'mmr' / 'strategy_runtime.yaml'
        entries = (yaml.safe_load(config.read_text()) or {}).get('strategies', []) if config.exists() else []
        return list(said), entries

    return run


class TestDeployDoesNotArmIt:
    @pytest.mark.parametrize('name', RESERVED)
    def test_auto_execute_under_such_a_name_is_refused_and_nothing_is_written(self, deploy, name):
        said, entries = deploy(name, True)

        assert entries == []
        (success, message), = said
        assert success is False and message.startswith('deploy refused: ')
        assert f'{name!r}' in message and "operator's" in message
        assert 'global, manual, operator, proposal' in message and 'cancel' in message and 'stop' in message
        assert 'gauntlet' not in message, 'the gauntlet is not what is in the way'

    def test_the_name_is_the_reason_given_also_when_the_source_has_no_pass(self, deploy, tmp_path):
        """Told to run the gauntlet, the operator would run it and be refused again."""
        other = tmp_path / 'strategies' / 'unseen.py'
        other.write_text(_SOURCE + '\n# no gauntlet record for this one\n')

        said, entries = deploy('operator', True, module_path=str(other))

        assert entries == [] and len(said) == 1
        assert "operator's" in said[0][1] and 'gauntlet' not in said[0][1]

    @pytest.mark.parametrize('name', RESERVED)
    def test_control_without_auto_execute_such_a_name_deploys_as_before(self, deploy, name):
        said, entries = deploy(name, False)

        assert [entry['name'] for entry in entries] == [name] and 'auto_execute' not in entries[0]
        assert not [message for _, message in said if 'refused' in message]

    @pytest.mark.parametrize('name', ['Global', 'globals', 'alpha'])
    def test_control_another_name_deploys_auto_executing_as_before(self, deploy, name):
        said, entries = deploy(name, True)

        assert [(entry['name'], entry.get('auto_execute')) for entry in entries] == [(name, True)]
        assert not [message for _, message in said if 'refused' in message]

    def test_what_deploy_refuses_is_what_the_loader_would_not_arm(self, deploy, tmp_path, tmp_duckdb_path):
        """One rule for both doors: deploy asks the loader's own function."""
        for name in RESERVED + LOOKALIKES:
            _, entries = deploy(name, True)
            written = any(entry['name'] == name for entry in entries)
            assert written is not strategy_runtime.named_like_the_operator(name), name
