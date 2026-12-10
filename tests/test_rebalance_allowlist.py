"""The rebalancer cannot approve, place, cancel, close or change a limit - stated as ALLOWLISTS.

``tests/test_rebalance_static.py`` says the same with a list of forbidden NAMES, and a list of forbidden
names accepts everything it does not name. Six kinds of dead code added to the real package passed it
(gap register G40, S14-D84): SDK order and policy methods that are not on the list (``_place_order``,
``to_market``, ``set_risk_limits`` ...), writes through the proposal store (``update_metadata``),
dynamic dispatch (``operator.methodcaller``, an aliased ``getattr``, ``vars(type(x))[...]``), imports of
the SDK / the trading runtime / the wire from other modules, raw ``UPDATE`` SQL on the proposal table,
and a sub-package (the scan was not recursive). Calls placed in ``SdkGateway.connect()`` passed every
functional test too, because no test executed it.

Here every rule is the other way round: what the package MAY import, which members of the trading
surface it may name (the surface is read off the real classes, so a method added to the SDK tomorrow is
forbidden without anyone remembering to list it), what it may do with the SDK handle and the two stores,
which SQL statements it may hold and what it may call on a database connection, which builtins and
dunders it may touch, which members of a file path it may name (it reads targets files and writes,
renames and removes nothing: a YAML file is another way to change what trades), and exactly which
commands ``scripts/sleeve_upkeep.py`` may run. Anything else - including a new module - fails until it
is added here by someone who has looked at it.

What a static check on Python cannot do is prove: it reads names, not types. A call made through a
name the package already uses for its own data (``.append(``, which on a DuckDB connection writes a
table), on an object the rules cannot follow back to a connection, a store or the SDK, is not seen.
The ports (``test_ports_cannot_express_a_trading_action``) and the fakes that raise on a trading call
are the other two layers.
"""
from __future__ import annotations

import ast
import builtins
import datetime as dt
import json
import re
import tempfile
from functools import lru_cache
from pathlib import Path

import pytest
from hypothesis import given, settings, strategies as st

from test_sleeve_upkeep import upkeep

REPO = Path(__file__).resolve().parents[1]
PACKAGE = REPO / 'trader' / 'rebalance'
GATEWAY = 'sdk_gateway.py'

# The package, whole. A new module (or a sub-package) is listed here - and in the tables below - or fails.
FILES = {'__init__.py', '__main__.py', 'fills.py', 'offline.py', 'plan.py', 'ports.py', 'propose.py',
         'render.py', 'sdk_gateway.py', 'status.py', 'targets.py'}


def _modules() -> list[str]:
    """Every Python file under the package, sub-packages included, whether or not it is listed above."""
    return sorted(path.relative_to(PACKAGE).as_posix() for path in PACKAGE.rglob('*.py'))


@lru_cache(maxsize=None)
def _tree(name: str) -> ast.Module:
    return ast.parse((PACKAGE / name).read_text(encoding='utf-8'), filename=name)


@lru_cache(maxsize=None)
def _parents(name: str) -> dict:
    return {child: parent for parent in ast.walk(_tree(name)) for child in ast.iter_child_nodes(parent)}


def _attributes(name: str) -> set[str]:
    return {node.attr for node in ast.walk(_tree(name)) if isinstance(node, ast.Attribute)}


def _where(name: str, node: ast.AST) -> str:
    return f'trader/rebalance/{name}:{getattr(node, "lineno", "?")}'


# ---------------------------------------------------------------------------
# 1. The files
# ---------------------------------------------------------------------------

def test_the_package_is_exactly_these_files():
    found = {path.relative_to(PACKAGE).as_posix() for path in PACKAGE.rglob('*')
             if path.is_file() and '__pycache__' not in path.parts}
    assert found == FILES, (f'unlisted: {sorted(found - FILES)}; missing: {sorted(FILES - found)}. A new file '
                            f'is added to FILES and to every table in {Path(__file__).name} after review')


# ---------------------------------------------------------------------------
# 2. Imports (module level and function level, every module)
# ---------------------------------------------------------------------------

# 'module' = `import module`; 'module:name' = `from module import name`. Sibling modules are listed
# without names. `typing` and `__future__` are not listed: they can do nothing.
IMPORTS = {
    '__init__.py': {'trader.rebalance.fills', 'trader.rebalance.plan', 'trader.rebalance.ports',
                    'trader.rebalance.propose', 'trader.rebalance.status', 'trader.rebalance.targets'},
    '__main__.py': {'argparse', 'datetime', 'json', 'logging', 'os', 'sys',
                    'trader.rebalance.fills', 'trader.rebalance.offline', 'trader.rebalance.plan',
                    'trader.rebalance.ports', 'trader.rebalance.propose', 'trader.rebalance.render',
                    'trader.rebalance.sdk_gateway', 'trader.rebalance.status', 'trader.rebalance.targets',
                    'trader.trading.risk_gate:RiskLimits'},
    'fills.py': {'dataclasses:dataclass', 'dataclasses:field', 'datetime', 'math', 'zoneinfo:ZoneInfo',
                 'trader.data.duckdb_store:DuckDBConnection',
                 'trader.rebalance.plan', 'trader.rebalance.ports', 'trader.rebalance.targets'},
    'offline.py': {'datetime', 'duckdb', 'math', 'pathlib:Path',
                   'trader.rebalance.plan', 'trader.rebalance.ports',
                   'trader.research.lowfreq.config:research_db_paths'},
    'plan.py': {'dataclasses:dataclass', 'dataclasses:field', 'datetime', 'exchange_calendars', 'math',
                'trader.common.logging_helper:setup_logging',
                'trader.rebalance.ports', 'trader.rebalance.targets',
                'trader.trading.order_math:reducible_quantity', 'trader.trading.order_math:whole_shares_for_notional'},
    'ports.py': {'dataclasses:dataclass', 'dataclasses:field', 'datetime'},
    'propose.py': {'dataclasses:dataclass',
                   'trader.rebalance.plan', 'trader.rebalance.ports', 'trader.rebalance.targets',
                   'trader.trading.proposal:ExecutionSpec'},
    'render.py': {'dataclasses',
                  'trader.rebalance.fills', 'trader.rebalance.plan', 'trader.rebalance.propose',
                  'trader.rebalance.status', 'trader.rebalance.targets'},
    'sdk_gateway.py': {'datetime', 'deal', 'math', 'sys',
                       'trader.common.logging_helper:setup_logging',
                       'trader.rebalance.fills', 'trader.rebalance.ports',
                       'trader.sdk:MMR'},
    'status.py': {'dataclasses:dataclass', 'dataclasses:field', 'datetime',
                  'trader.rebalance.plan', 'trader.rebalance.ports', 'trader.rebalance.targets'},
    'targets.py': {'dataclasses:dataclass', 'dataclasses:field', 'datetime', 'decimal:Decimal',
                   'decimal:InvalidOperation', 'json', 'math', 'os', 'pathlib:Path', 're'},
}


def _imports(name: str) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(_tree(name)):
        if isinstance(node, ast.Import):
            found |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, f'{_where(name, node)}: relative import'
            module = node.module or ''
            if module in ('typing', '__future__'):
                continue
            found |= {module} if module.startswith('trader.rebalance.') else {f'{module}:{alias.name}'
                                                                              for alias in node.names}
    return found


@pytest.mark.parametrize('name', _modules())
def test_a_module_imports_exactly_what_is_listed_for_it(name):
    assert _imports(name) == IMPORTS.get(name, set()), f'trader/rebalance/{name}'


def test_only_the_gateway_imports_the_sdk_and_only_the_cli_imports_the_gateway():
    importers_of = {}
    for name in _modules():
        for item in _imports(name):
            importers_of.setdefault(item.split(':')[0], set()).add(name)
    assert importers_of.get('trader.sdk') == {GATEWAY}
    assert importers_of.get('trader.rebalance.sdk_gateway') == {'__main__.py'}
    outside = {module for module in importers_of if module.startswith('trader.') and
               not module.startswith('trader.rebalance.')}
    assert outside == {'trader.sdk',                       # the adapter's one door
                       'trader.trading.order_math',        # the contracted pure kernel: shares for a notional
                       'trader.trading.proposal',          # ExecutionSpec, a value object
                       'trader.trading.risk_gate',         # RiskLimits.load, a config read
                       'trader.data.duckdb_store',         # the journal's connection
                       'trader.common.logging_helper',
                       'trader.research.lowfreq.config'}   # the offline dry run's bars database path


# What the package reads off each module it imports whole.
MODULE_MEMBERS = {
    'argparse': {'ArgumentParser', 'ArgumentTypeError', 'Namespace'},
    'dataclasses': {'asdict'},
    'datetime': {'date', 'datetime', 'timedelta', 'timezone'},
    'deal': {'ensure', 'has'},
    'duckdb': {'connect'},
    'exchange_calendars': {'get_calendar'},
    'json': {'JSONDecodeError', 'dumps', 'loads'},
    'logging': {'INFO', 'disable', 'root'},
    'math': {'floor', 'fsum', 'isfinite'},
    'os': {'environ'},
    're': {'compile'},
    'sys': {'exit', 'float_info', 'stderr', 'stdout'},
}


def test_an_imported_module_is_used_only_for_the_members_listed_and_is_never_handed_on():
    used: dict[str, set[str]] = {}
    for name in _modules():
        aliases = {alias.asname or alias.name: alias.name for node in ast.walk(_tree(name))
                   if isinstance(node, ast.Import) for alias in node.names}
        for node in ast.walk(_tree(name)):
            if isinstance(node, ast.Name) and node.id in aliases and isinstance(node.ctx, ast.Load):
                parent = _parents(name)[node]
                assert isinstance(parent, ast.Attribute) and parent.value is node, (
                    f'{_where(name, node)}: module {aliases[node.id]} used as a value')
                used.setdefault(aliases[node.id], set()).add(parent.attr)
    assert used == MODULE_MEMBERS


# ---------------------------------------------------------------------------
# 3. The trading surface, read off the real classes
# ---------------------------------------------------------------------------

def _public_and_private(cls) -> set[str]:
    return {member for member in dir(cls) if not (member.startswith('__') and member.endswith('__'))}


def _instance_attributes(source: Path, class_name: str) -> set[str]:
    """Attributes a class assigns on ``self`` (they are not in ``dir(cls)``): MMR._client, MMR._container ..."""
    tree = ast.parse(source.read_text(encoding='utf-8'))
    (cls,) = [node for node in ast.walk(tree) if isinstance(node, ast.ClassDef) and node.name == class_name]
    return {node.attr for node in ast.walk(cls)
            if isinstance(node, ast.Attribute) and isinstance(node.ctx, ast.Store)
            and isinstance(node.value, ast.Name) and node.value.id == 'self'}


@lru_cache(maxsize=None)
def _trading_surface() -> frozenset[str]:
    """Every member name of every object through which an order, a cancel, an approval or a limit can be
    reached: the SDK, the RPC client and the endpoints it can name, the trading runtime, the placement
    chokepoint, the two stores and the DI container."""
    from trader.container import Container
    from trader.data.position_groups import PositionGroupStore
    from trader.data.proposal_store import ProposalStore
    from trader.messaging.clientserver import RPCClient
    from trader.messaging.strategy_service_api import StrategyServiceApi
    from trader.messaging.trader_service_api import TraderServiceApi
    from trader.sdk import MMR
    from trader.trading.executioner import TradeExecutioner
    from trader.trading.trading_runtime import Trader
    surface: set[str] = set()
    for cls in (MMR, RPCClient, TraderServiceApi, StrategyServiceApi, Trader, TradeExecutioner, ProposalStore,
                PositionGroupStore, Container):
        surface |= _public_and_private(cls)
    surface |= _instance_attributes(REPO / 'trader' / 'sdk.py', 'MMR')
    return frozenset(surface)


# The eleven members of trader.sdk.MMR the adapter uses, the three store methods, and the container read.
SDK_MEMBERS = {'connect', 'close', '_container', '_proposal_store', 'positions', '_get_portfolio_state',
               'execution_snapshot', 'snapshot', 'snapshots_by_symbol', '_group_store', 'propose'}
STORE_MEMBERS = {'query', 'get_group', 'create_group'}

# Per module: the names it uses that ALSO name something on the trading surface. Outside the gateway
# every one of them is the package's own vocabulary (the comment says what it is here).
SURFACE_NAMES = {
    GATEWAY: SDK_MEMBERS | STORE_MEMBERS | {
        'config',           # self._mmr._container.config(): where the journal lives
        'get',              # dict.get
        'status'},          # TradeProposal.status, a field
    '__main__.py': {'connect',      # SdkGateway.connect, the production constructor
                    'config',       # args.config
                    'get'},         # os.environ.get
    'fills.py': {'get', 'orders', 'status'},        # ExecutionEvidence.orders, ProposalRecord.status
    'offline.py': {'close', 'connect', 'get'},      # duckdb.connect(read_only=True) and its close()
    'plan.py': {'get', 'orders', 'status'},         # Plan.orders, ProposalRecord.status
    'ports.py': {'status'},
    'propose.py': {'orders', 'propose', 'status'},  # the Proposer PORT's propose
    'render.py': {'get', 'orders', 'status'},
    'status.py': {'get'},
    'targets.py': {'get'},
}


def test_the_surface_is_what_it_is_expected_to_be():
    """A guard on the guard: if the classes stop exposing the trading methods, rule 3 checks nothing."""
    surface = _trading_surface()
    for member in ('approve', 'buy', 'sell', 'cancel', 'cancel_all', 'close_position', '_place_order', 'to_market',
                   'set_risk_limits', 'place_order_simple', 'place_expressive_order', 'place_standalone_order',
                   'emergency_close_position', 'update_metadata', 'try_transition', 'update_status', 'delete',
                   '_client', 'rpc', 'resize_position', 'close_strategy_holding', 'acknowledge_restore_marker',
                   'settle_order_reservation', 'resolve_execution_intent', 'enable_strategy', 'reject'):
        assert member in surface, member
    assert len(surface) > 300


@pytest.mark.parametrize('name', _modules())
def test_a_module_names_only_the_listed_members_of_the_trading_surface(name):
    named = _attributes(name) & _trading_surface()
    assert named == SURFACE_NAMES.get(name, set()), (
        f'trader/rebalance/{name}: not allowed {sorted(named - SURFACE_NAMES.get(name, set()))}; '
        f'listed but unused {sorted(SURFACE_NAMES.get(name, set()) - named)}')


# ---------------------------------------------------------------------------
# 4. The SDK handle and the stores, in the one module that holds them
# ---------------------------------------------------------------------------

def _is_self_attribute(node: ast.AST, attribute: str) -> bool:
    return (isinstance(node, ast.Attribute) and node.attr == attribute
            and isinstance(node.value, ast.Name) and node.value.id == 'self')


def _function(name: str, function: str) -> ast.FunctionDef:
    (found,) = [node for node in ast.walk(_tree(name))
                if isinstance(node, ast.FunctionDef) and node.name == function]
    return found


def _enclosing_function(name: str, node: ast.AST) -> ast.FunctionDef:
    parents = _parents(name)
    while not isinstance(node, ast.FunctionDef):
        node = parents[node]
    return node


def test_the_sdk_handle_exists_only_in_the_gateway_and_only_as_self_mmr():
    for name in _modules():
        for node in ast.walk(_tree(name)):
            if isinstance(node, ast.Attribute) and node.attr == '_mmr':
                assert name == GATEWAY and _is_self_attribute(node, '_mmr'), (
                    f'{_where(name, node)}: the SDK handle reached from outside the adapter')


def test_private_members_are_read_only_off_self_except_the_four_sdk_ones():
    for name in _modules():
        foreign = {node.attr for node in ast.walk(_tree(name))
                   if isinstance(node, ast.Attribute) and node.attr.startswith('_') and not node.attr.startswith('__')
                   and not (isinstance(node.value, ast.Name) and node.value.id in ('self', 'cls'))}
        expected = {'_container', '_proposal_store', '_get_portfolio_state', '_group_store'} if name == GATEWAY else set()
        assert foreign == expected, f'trader/rebalance/{name}'


def test_the_adapter_uses_exactly_ten_members_of_the_sdk_it_holds_and_never_hands_it_on():
    parents, used = _parents(GATEWAY), set()
    stores = 0
    for node in ast.walk(_tree(GATEWAY)):
        if not _is_self_attribute(node, '_mmr'):
            continue
        parent = parents[node]
        if isinstance(node.ctx, ast.Store):
            stores += 1
            assert isinstance(parent, ast.Assign) and isinstance(parent.value, ast.Name) and parent.value.id == 'mmr'
            assert _enclosing_function(GATEWAY, node).name == '__init__'
            continue
        assert isinstance(parent, ast.Attribute) and parent.value is node, (
            f'{_where(GATEWAY, node)}: self._mmr used as a value (aliased, passed on or returned)')
        used.add(parent.attr)
    assert stores == 1
    assert used == SDK_MEMBERS - {'connect'}


def test_the_production_constructor_builds_the_sdk_connects_it_and_wraps_it():
    """SdkGateway.connect(): no test executed it, so a call placed there passed everything."""
    connect, parents = _function(GATEWAY, 'connect'), _parents(GATEWAY)
    loads = [node for node in ast.walk(connect)
             if isinstance(node, ast.Name) and node.id == 'mmr' and isinstance(node.ctx, ast.Load)]
    members, handed_on = set(), 0
    for node in loads:
        parent = parents[node]
        if isinstance(parent, ast.Attribute):
            members.add(parent.attr)
        else:
            assert (isinstance(parent, ast.Call) and isinstance(parent.func, ast.Name) and parent.func.id == 'cls'
                    and parent.args == [node]), f'{_where(GATEWAY, node)}: the new SDK object handed elsewhere'
            handed_on += 1
    assert members == {'connect'} and handed_on == 1
    assert [ast.unparse(statement) for statement in connect.body] == [
        'from trader.sdk import MMR',
        'mmr = MMR(config_file=config_file, timeout=timeout)',
        'mmr.connect()',
        'return cls(mmr, connected=True)',
    ]
    constructors = [node for node in ast.walk(_tree(GATEWAY))
                    if isinstance(node, ast.Name) and node.id == 'MMR' and isinstance(node.ctx, ast.Load)]
    assert len(constructors) == 1 and _enclosing_function(GATEWAY, constructors[0]) is connect


@pytest.mark.parametrize('accessor, members', [('_proposal_store', {'query'}),
                                               ('_group_store', {'get_group', 'create_group'})])
def test_a_store_is_bound_to_a_local_name_and_only_these_methods_are_called_on_it(accessor, members):
    parents, used, bindings = _parents(GATEWAY), set(), 0
    for node in ast.walk(_tree(GATEWAY)):
        if not (isinstance(node, ast.Attribute) and node.attr == accessor and _is_self_attribute(node.value, '_mmr')):
            continue
        call = parents[node]
        assert isinstance(call, ast.Call) and call.func is node and not call.args and not call.keywords
        assign = parents[call]
        assert (isinstance(assign, ast.Assign) and len(assign.targets) == 1
                and isinstance(assign.targets[0], ast.Name)), (
            f'{_where(GATEWAY, node)}: the store must be bound to a local name, not used in place')
        local, bindings = assign.targets[0].id, bindings + 1
        for use in ast.walk(_enclosing_function(GATEWAY, node)):
            if isinstance(use, ast.Name) and use.id == local and isinstance(use.ctx, ast.Load):
                reader = parents[use]
                assert isinstance(reader, ast.Attribute) and reader.value is use, (
                    f'{_where(GATEWAY, use)}: the store handed on')
                used.add(reader.attr)
    assert bindings == 1 and used == members


def test_the_container_is_read_for_one_thing_the_journals_path():
    parents = _parents(GATEWAY)
    reads = [node for node in ast.walk(_tree(GATEWAY))
             if isinstance(node, ast.Attribute) and node.attr == '_container']
    assert len(reads) == 1
    config = parents[reads[0]]
    call = parents[config]
    get = parents[call]
    lookup = parents[get]
    assert isinstance(config, ast.Attribute) and config.attr == 'config'
    assert isinstance(call, ast.Call) and not call.args and not call.keywords
    assert isinstance(get, ast.Attribute) and get.attr == 'get'
    assert isinstance(lookup, ast.Call) and ast.unparse(lookup.args[0]) == "'duckdb_path'"


def test_the_stores_and_the_database_are_reached_from_two_modules_only():
    holders = {'query': {GATEWAY}, 'get_group': {GATEWAY}, 'create_group': {GATEWAY},
               'execute': {'fills.py', 'offline.py'}, 'execute_atomic': {'fills.py'}, 'get_instance': {'fills.py'},
               'db': {'fills.py'}}
    for member, expected in holders.items():
        assert {name for name in _modules() if member in _attributes(name)} == expected, member


# ---------------------------------------------------------------------------
# 5. Nothing that turns a string into a call
# ---------------------------------------------------------------------------

BUILTINS_USED = {'ConnectionError', 'Exception', 'FileNotFoundError', 'OSError', 'OverflowError', 'TypeError',
                 'ValueError', '__name__', 'abs', 'all', 'any', 'bool', 'callable', 'classmethod', 'dict',
                 'enumerate', 'float', 'frozenset', 'getattr', 'int', 'isinstance', 'len', 'list', 'max', 'min',
                 'print', 'property', 'range', 'repr', 'set', 'sorted', 'staticmethod', 'str', 'sum', 'super',
                 'tuple', 'type'}
DUNDERS_USED = {'__main__.py': {'__name__'}, 'plan.py': {'__init__'}, 'propose.py': {'__dict__', '__name__'},
                'sdk_gateway.py': {'__name__'}, 'targets.py': {'__name__'}}


def _annotations(name: str) -> set[int]:
    """ids of every node inside a type annotation (`kind: type | tuple[type, ...]` is not a use of type)."""
    inside: set[int] = set()
    for node in ast.walk(_tree(name)):
        notes = []
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            arguments = node.args
            notes = [a.annotation for a in (*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs,
                                            arguments.vararg, arguments.kwarg) if a is not None]
            notes.append(node.returns)
        elif isinstance(node, ast.AnnAssign):
            notes = [node.annotation]
        for note in notes:
            if note is not None:
                inside |= {id(part) for part in ast.walk(note)}
    return inside


def _names_used(name: str) -> list[ast.Name]:
    skipped = _annotations(name)
    return [node for node in ast.walk(_tree(name))
            if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load) and id(node) not in skipped]


def test_the_builtins_the_package_touches_are_the_listed_ones():
    touched = set()
    for name in _modules():
        touched |= {node.id for node in _names_used(name)} & set(dir(builtins))
    assert touched <= BUILTINS_USED, f'not allowed: {sorted(touched - BUILTINS_USED)}'
    for refused in ('eval', 'exec', 'compile', '__import__', 'globals', 'locals', 'vars', 'setattr', 'delattr',
                    'open', 'input', 'breakpoint', 'memoryview', 'dir', 'hasattr'):
        assert refused not in BUILTINS_USED


def test_the_only_dunder_names_the_package_refers_to_are_its_module_name_and_its_export_list():
    """`__builtins__['getattr']` is getattr under a name the rule above does not know: __builtins__,
    __loader__ and __spec__ are module globals, not members of builtins."""
    allowed = {'__init__.py': {'__all__'}, '__main__.py': {'__name__'}}
    for name in _modules():
        dunders = {node.id for node in ast.walk(_tree(name))
                   if isinstance(node, ast.Name) and node.id.startswith('__') and node.id.endswith('__')}
        assert dunders == allowed.get(name, set()), f'trader/rebalance/{name}: {sorted(dunders)}'


def test_getattr_only_ever_asks_for_close_and_type_only_ever_for_a_name():
    for name in _modules():
        parents = _parents(name)
        for node in _names_used(name):
            if node.id not in ('getattr', 'type'):
                continue
            call = parents[node]
            assert isinstance(call, ast.Call) and call.func is node, (
                f'{_where(name, node)}: {node.id} used as a value (aliased or passed on)')
            if node.id == 'getattr':
                assert len(call.args) == 3 and ast.unparse(call.args[1]) == "'close'" and name == '__main__.py', (
                    f'{_where(name, node)}: getattr of something other than the literal close')
            else:
                reader = parents[call]
                assert (len(call.args) == 1 and not call.keywords and isinstance(reader, ast.Attribute)
                        and reader.attr == '__name__'), f'{_where(name, node)}: type() used for more than a name'


@pytest.mark.parametrize('name', _modules())
def test_the_dunders_a_module_touches_are_the_listed_ones(name):
    parents = _parents(name)
    dunders = set()
    for node in ast.walk(_tree(name)):
        if isinstance(node, ast.Attribute) and node.attr.startswith('__') and node.attr.endswith('__'):
            dunders.add(node.attr)
            if node.attr == '__dict__':            # targets.strategy.__dict__.copy(): a copy of a value object
                assert isinstance(parents[node], ast.Attribute) and parents[node].attr == 'copy'
            if node.attr == '__init__':            # super().__init__(...)
                assert ast.unparse(node.value) == 'super()'
    assert dunders == DUNDERS_USED.get(name, set())


# ---------------------------------------------------------------------------
# 6. SQL: the journal the package owns, and two read-only looks
# ---------------------------------------------------------------------------

TABLES = {'sleeve_fills', 'duckdb_tables', 'pit_daily_bars'}
_STATEMENT = re.compile(r'(?is)^\s*(select|insert|update|delete|create|drop|alter|attach|detach|copy|truncate|merge|'
                        r'replace|pragma|call|export|import|install|load|set|vacuum|checkpoint|with|begin|commit|'
                        r'grant|use)\b')
_SQL_WORD = re.compile(r'(?i)\b(from|into|table|set|values|where|database|schema|view|index)\b')
_TABLE = re.compile(r'(?i)\b(?:from|into|join|update|table(?:\s+if\s+not\s+exists)?)\s+([A-Za-z_][\w.]*)')


def _constants(name: str) -> dict[str, str]:
    """Module-level NAME = 'text' assignments."""
    return {target.id: node.value.value for node in _tree(name).body if isinstance(node, ast.Assign)
            and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str)
            for target in node.targets if isinstance(target, ast.Name)}


def _text(name: str, node: ast.AST) -> str | None:
    """The string an expression denotes when it is a literal, an f-string over module constants, or a
    module constant; None when it is built at run time."""
    constants = _constants(name)
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name):
        return constants.get(node.id)
    if isinstance(node, ast.JoinedStr):
        parts = []
        for value in node.values:
            if isinstance(value, ast.Constant):
                parts.append(str(value.value))
            elif (isinstance(value, ast.FormattedValue) and isinstance(value.value, ast.Name)
                  and value.value.id in constants and value.format_spec is None and value.conversion == -1):
                parts.append(constants[value.value.id])
            else:
                return None
        return ''.join(parts)
    return None


def _strings(name: str) -> list[tuple[ast.AST, str | None]]:
    """Every string in a module that is not a docstring: (node, text or None when built at run time)."""
    tree, parents = _tree(name), _parents(name)
    docstrings = {id(node.body[0].value) for node in ast.walk(tree)
                  if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
                  and node.body and isinstance(node.body[0], ast.Expr)
                  and isinstance(node.body[0].value, ast.Constant) and isinstance(node.body[0].value.value, str)}
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            found.append((node, _text(name, node)))
        elif (isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings
              and not isinstance(parents.get(node), (ast.JoinedStr, ast.FormattedValue))):
            found.append((node, node.value))
    return found


def _is_sql(text: str) -> bool:
    return bool(_STATEMENT.match(text) and _SQL_WORD.search(text))


def test_the_sql_the_package_holds_reads_three_tables_and_writes_one():
    statements: dict[str, list[str]] = {}
    for name in _modules():
        for node, text in _strings(name):
            if text is None:                       # an f-string over something that is not a module constant
                literal = ''.join(str(v.value) for v in node.values if isinstance(v, ast.Constant))
                assert not _is_sql(literal), f'{_where(name, node)}: SQL built from a run-time value'
                continue
            if _is_sql(text):
                statements.setdefault(name, []).append(' '.join(text.split()))
    assert set(statements) == {'fills.py', 'offline.py'}
    for name, texts in statements.items():
        for text in texts:
            verb = _STATEMENT.match(text).group(1).lower()
            tables = set(_TABLE.findall(text))
            assert tables and tables <= TABLES, f'trader/rebalance/{name}: {text!r} names {sorted(tables - TABLES)}'
            if verb == 'select':
                continue
            # the only writes: the journal's own schema and its insert, in the module that owns it
            assert name == 'fills.py' and tables == {'sleeve_fills'}, f'trader/rebalance/{name}: {text!r}'
            assert (text.startswith('CREATE TABLE IF NOT EXISTS sleeve_fills (')
                    or text.startswith('INSERT INTO sleeve_fills (')), text
    assert _constants('fills.py')['TABLE'] == 'sleeve_fills'
    assert sorted(_STATEMENT.match(t).group(1).upper() for t in statements['offline.py']) == ['SELECT']
    assert sorted({_STATEMENT.match(t).group(1).upper() for t in statements['fills.py']}) == ['CREATE', 'INSERT', 'SELECT']


def test_what_is_executed_is_always_one_of_those_statements_written_out_in_place():
    executed: dict[str, int] = {}
    for name in _modules():
        for node in ast.walk(_tree(name)):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'execute':
                text = _text(name, node.args[0]) if node.args else None
                assert text is not None and _is_sql(text), (
                    f'{_where(name, node)}: execute() of something that is not a literal statement')
                executed[name] = executed.get(name, 0) + 1
    # fills.py: table-exists probe, schema, dedupe probe, insert, holdings, list. offline.py: the closes.
    assert executed == {'fills.py': 6, 'offline.py': 1}


# A statement can be run without `execute` and without a literal: `conn.sql('UP' + 'DATE proposals ...')`,
# `conn.executemany(verb + ' proposals SET status = ? WHERE id = ?', rows)`. So what may be CALLED on a
# database connection is listed too. Per module: the names it uses that are also members of a DuckDB
# connection or of the project's connection wrapper (the comment says what each is here). Names that
# Python's own containers have as well (`append`, `values`) are not counted - the package appends to
# lists everywhere - and are closed for the connection itself by the rule after this one.
DATABASE_NAMES = {
    '__main__.py': {'complete'},                                # ProposeResult.complete
    'fills.py': {'execute', 'fetchone', 'fetchall',             # on the connection the wrapper hands a callback
                 'execute_atomic', 'get_instance',              # on the wrapper
                 'complete'},                                   # ExecutionEvidence.complete
    'offline.py': {'execute', 'fetchall', 'close'},             # the read-only bars database
    'render.py': {'complete'},
    'sdk_gateway.py': {'close', 'query'},                       # SdkGateway.close; ProposalStore.query
}


@pytest.mark.parametrize('name', _modules())
def test_a_module_names_only_the_listed_members_of_a_database_connection(name):
    import duckdb
    from trader.data.duckdb_store import DuckDBConnection
    surface = _public_and_private(duckdb.DuckDBPyConnection) | _public_and_private(DuckDBConnection)
    assert {'sql', 'executemany', 'execute', 'append', 'table', 'register', 'commit', 'cursor', 'query',
            'execute_atomic'} <= surface                             # the guard on the guard
    for container in (dict, list, set, frozenset, tuple, str):
        surface -= set(dir(container))
    assert {'sql', 'executemany', 'execute', 'table', 'register', 'execute_atomic'} <= surface
    assert _attributes(name) & surface == DATABASE_NAMES.get(name, set()), f'trader/rebalance/{name}'


def test_a_connection_is_only_asked_to_execute_and_what_it_answers_only_to_fetch():
    """In the two modules that hold one. `append` is not in the table above - and a DuckDB connection
    has an `append` that writes a table: on the connection itself only these are read, it is never
    used as a value (so it has no other name), and what `execute` returns is fetched from or dropped."""
    for name, handle, allowed in (('fills.py', 'conn', {'execute'}), ('offline.py', 'con', {'execute', 'close'})):
        parents = _parents(name)
        read = {node.attr for node in ast.walk(_tree(name)) if isinstance(node, ast.Attribute)
                and isinstance(node.value, ast.Name) and node.value.id == handle}
        assert read == allowed, f'trader/rebalance/{name}: {sorted(read)} read off the connection'
        for node in ast.walk(_tree(name)):
            if isinstance(node, ast.Name) and node.id == handle and isinstance(node.ctx, ast.Load):
                parent = parents[node]
                to_the_table_probe = (isinstance(parent, ast.Call) and parent.args == [node] and not parent.keywords
                                      and ast.unparse(parent.func) == 'self._exists')
                assert (isinstance(parent, ast.Attribute) and parent.value is node) or to_the_table_probe, (
                    f'{_where(name, node)}: the connection used as a value (aliased or handed on)')
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'execute'
                    and isinstance(node.func.value, ast.Name) and node.func.value.id == handle):
                user = parents[node]
                fetched = isinstance(user, ast.Attribute) and user.attr in ('fetchone', 'fetchall')
                assert fetched or isinstance(user, ast.Expr), (
                    f'{_where(name, node)}: the result of execute() used for more than a fetch')
    # fills.py never opens a connection: it is handed one by execute_atomic, in these callbacks only
    callbacks = sorted(ast.unparse(node.args[0]) for node in ast.walk(_tree('fills.py')) if isinstance(node, ast.Call)
                       and isinstance(node.func, ast.Attribute) and node.func.attr == 'execute_atomic')
    assert callbacks == ['_insert', '_read', '_read', 'self._exists']
    handed = [node for node in ast.walk(_tree('fills.py'))
              if isinstance(node, ast.FunctionDef) and node.name in ('_exists', '_insert', '_read')]
    assert len(handed) == 4 and all([argument.arg for argument in node.args.args] == ['conn'] for node in handed)
    # offline.py: the one connection is the one opened read-only, bound to `con`
    opened = [ast.unparse(node.targets[0]) for node in ast.walk(_tree('offline.py')) if isinstance(node, ast.Assign)
              and isinstance(node.value, ast.Call) and ast.unparse(node.value.func) == 'duckdb.connect']
    assert opened == ['con']


def test_the_offline_bars_database_is_opened_read_only_and_the_journal_through_the_project_wrapper():
    opens = [(name, node) for name in _modules() for node in ast.walk(_tree(name))
             if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'connect'
             and isinstance(node.func.value, ast.Name) and node.func.value.id == 'duckdb']
    assert [name for name, _ in opens] == ['offline.py']
    assert [ast.unparse(keyword) for keyword in opens[0][1].keywords] == ['read_only=True']
    wrapped = [ast.unparse(node) for node in ast.walk(_tree('fills.py'))
               if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'get_instance']
    assert wrapped == ['DuckDBConnection.get_instance(duckdb_path)']


# ---------------------------------------------------------------------------
# 7. Files: targets are read; nothing is written, renamed or removed
# ---------------------------------------------------------------------------

# A file is another way to change what trades: trader.yaml carries the risk limits, the trading
# filter's YAML is reloaded live, strategy_runtime.yaml deploys a strategy. Per module, the names it
# uses that are ALSO members of pathlib.Path (the comment says what each is here).
PATH_MEMBERS = {
    '__main__.py': {'root'},                             # logging.root
    'fills.py': {'replace'},                             # datetime.replace(tzinfo=...)
    'offline.py': {'expanduser', 'is_file'},
    'propose.py': {'group'},                             # the proposal's position group
    'render.py': {'group'},
    'sdk_gateway.py': {'group', 'replace'},
    'targets.py': {'expanduser', 'glob', 'home', 'is_dir', 'is_file', 'match', 'read_text', 'stem'},
}


@pytest.mark.parametrize('name', _modules())
def test_a_module_names_only_the_listed_members_of_a_path_and_none_that_writes(name):
    import pathlib
    surface = {member for member in dir(pathlib.Path) if not (member.startswith('__') and member.endswith('__'))}
    assert {'write_text', 'write_bytes', 'unlink', 'rename', 'replace', 'mkdir', 'rmdir', 'touch', 'open', 'chmod',
            'symlink_to'} <= surface                     # the guard on the guard
    assert _attributes(name) & surface == PATH_MEMBERS.get(name, set()), f'trader/rebalance/{name}'
    for node in ast.walk(_tree(name)):                   # .replace(...) is only ever datetime.replace(tzinfo=...)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'replace':
            assert not node.args and [keyword.arg for keyword in node.keywords] == ['tzinfo'], _where(name, node)


# ---------------------------------------------------------------------------
# 8. The holdings clamp is the contracted kernel
# ---------------------------------------------------------------------------

def test_the_holdings_clamp_is_the_contracted_kernel_not_an_inline_min():
    """order_math.reducible_quantity is deal-contracted, CrossHair-checked and mutation-tested, and is the
    clamp the executor's close and the protective stop use. An inline min(journal, ib) is not that clamp:
    min(25.0, nan) is 25.0."""
    reconcile = _function('plan.py', 'reconcile_holdings')
    calls = [ast.unparse(node) for node in ast.walk(reconcile)
             if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in ('min', 'reducible_quantity')]
    assert calls == ['reducible_quantity(journal_qty, broker_qty)']
    import trader.rebalance.plan as plan
    import trader.trading.order_math as order_math
    assert plan.reducible_quantity is order_math.reducible_quantity


# ---------------------------------------------------------------------------
# 9. The commands the nightly upkeep job may run
# ---------------------------------------------------------------------------

UPKEEP = REPO / 'scripts' / 'sleeve_upkeep.py'
_DAY = r'\d{4}-\d{2}-\d{2}'
_SLEEVE = r'[a-z][a-z0-9_]*'
# Every argv after the interpreter matches ONE of these, whole. None creates, approves or cancels an
# order: `rebalance plan` is the dry run, and `rebalance propose` is not among them.
COMMANDS = {
    'bars': rf'scripts/build_pit_universe\.py --incremental --end {_DAY}',
    'splits': r'scripts/fetch_splits\.py',
    'adjust': r'scripts/pit_split_adjust\.py --apply --accept-refusals',
    'reconcile': rf'-m trader\.rebalance reconcile --sleeve {_SLEEVE}',
    'track': rf'-m trader\.lowfreq_live track --sleeve {_SLEEVE}',
    'fundamentals': r'scripts/fetch_fundamentals\.py --incremental',
    'targets': rf'-m trader\.lowfreq_live targets [a-z_]+/[a-z0-9_]+ --sleeve {_SLEEVE} --capital \S+ --as-of {_DAY}'
               r'( --params \{.*\})?',
    'plan': rf'-m trader\.rebalance plan --sleeve {_SLEEVE}',
}

_sleeve_names = st.lists(st.sampled_from(['paper_s2p', 'alpha', 'beta', 's2p_live', 'x9']), unique=True, max_size=4)
_sessions = st.dates(min_value=dt.date(2026, 1, 1), max_value=dt.date(2027, 12, 31))


@settings(max_examples=150, deadline=None)
@given(session=_sessions, sleeves=_sleeve_names, first_of_month=st.booleans(), skip_bars=st.booleans(),
       decided=st.sets(st.sampled_from(['paper_s2p', 'alpha', 'beta', 's2p_live', 'x9'])),
       capital=st.one_of(st.integers(1_000, 900_000), st.floats(1_000.0, 5e6, allow_nan=False)),
       params=st.sampled_from([{}, {'quantile': 0.2}, {'quantile': 0.1, 'buffer': 3}]),
       candidate=st.sampled_from([('equity', 's2p_top_quintile'), ('equity', 'momentum_12_1'), ('fx', 'carry')]))
def test_every_command_of_every_upkeep_run_is_one_of_the_eight(session, sleeves, first_of_month, skip_bars,
                                                               decided, capital, params, candidate):
    """For ALL sessions, sleeve sets, month starts, already-written decisions, capitals and parameters."""
    with tempfile.TemporaryDirectory() as tmp:
        targets_dir = Path(tmp)
        for sleeve in sleeves:
            folder = targets_dir / sleeve
            folder.mkdir()
            document = {'schema': 'mmr.targets.v1', 'sleeve': sleeve, 'as_of': '2025-12-01', 'capital_usd': capital,
                        'strategy': {'family': candidate[0], 'id': candidate[1], 'params': params},
                        'weights': {'AAPL': 0.5}}
            (folder / '2025-12-01.json').write_text(json.dumps(document), encoding='utf-8')
            if sleeve in decided:
                (folder / f'{session.isoformat()}.json').write_text(json.dumps(document), encoding='utf-8')
        steps = upkeep.plan_steps(session, sleeves, targets_dir, first_of_month=first_of_month, python='python3',
                                  reports_dir=targets_dir / 'reports', skip_bars=skip_bars)
    for step in steps:
        assert step.argv[0] == 'python3' and all(isinstance(part, str) for part in step.argv)
        assert step.name in COMMANDS, step
        assert re.fullmatch(COMMANDS[step.name], ' '.join(step.argv[1:])), step.argv
        assert step.sleeve in ('', *sleeves)
    assert {step.name for step in steps} <= ({'reconcile', 'track', 'fundamentals', 'targets', 'plan'}
                                             if skip_bars else set(COMMANDS))
    words = {part for step in steps for part in step.argv}
    assert not words & {'propose', 'approve', 'reject', 'buy', 'sell', 'close', 'cancel', 'cancel-all', 'to-market',
                        'resize-positions', 'protect', 'deploy', 'enable', 'rebuild', '--overwrite', '--yes'}


def test_the_upkeep_script_starts_processes_in_one_place_from_the_planned_steps_and_no_shell():
    tree = ast.parse(UPKEEP.read_text(encoding='utf-8'))
    parents = {child: parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module not in ('__future__', 'typing'):
            imported |= {f'{node.module}:{alias.name}' for alias in node.names}
    assert imported == {'argparse', 'datetime', 'json', 'os', 'subprocess', 'sys', 'pandas', 'exchange_calendars',
                        'dataclasses:dataclass', 'dataclasses:field', 'pathlib:Path',
                        'trader.rebalance.targets:default_targets_dir'}
    members = {'subprocess': set(), 'os': set()}
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id in members and isinstance(node.ctx, ast.Load):
            parent = parents[node]
            assert isinstance(parent, ast.Attribute) and parent.value is node
            members[node.id].add(parent.attr)
    assert members == {'subprocess': {'run', 'PIPE', 'STDOUT', 'DEVNULL'}, 'os': {'environ'}}
    runs = [node for node in ast.walk(tree) if isinstance(node, ast.Call) and ast.unparse(node.func) == 'subprocess.run']
    assert len(runs) == 1 and ast.unparse(runs[0].args[0]) == 'list(step.argv)'
    assert sorted(keyword.arg for keyword in runs[0].keywords) == ['cwd', 'env', 'stderr', 'stdin', 'stdout', 'text']
    steps_built_in = {_enclosing(parents, node).name for node in ast.walk(tree)
                      if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == 'Step'}
    assert steps_built_in == {'plan_steps'}
    touched = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)} & set(dir(builtins))
    assert not touched & {'eval', 'exec', 'compile', '__import__', 'getattr', 'setattr', 'globals', 'vars', 'open'}


def _enclosing(parents: dict, node: ast.AST) -> ast.FunctionDef:
    while not isinstance(node, ast.FunctionDef):
        node = parents[node]
    return node
