"""Every RPC endpoint is classified, and the classification is behaviour.

MMR has 70 ``@rpcmethod`` endpoints on three unauthenticated services (56 on
``trader_service``, 10 on ``strategy_service``, 4 on ``data_service``). Two of
them may open exposure and are gated for it. "Every other endpoint cannot" was
true by reading and held by convention: nothing enumerated the surface, so an
endpoint added tomorrow was reachable by every peer the day it merged, gated
or not (gap register G01, S13 property 3).

The table below is that enumeration. For every endpoint it states

* its CLASS - what the endpoint is allowed to cause;
* the OPERATIONS it performs on the service object behind it (the Trader, the
  StrategyRuntime and its executor, the DataService), read from the source.

and the tests hold the source to it four ways:

1. the walked ``@rpcmethod`` set equals the table - an unclassified endpoint
   fails the suite;
2. the operations an endpoint performs (AST, with local aliases and the
   module's own helpers resolved) are exactly its row;
3. a class may only use the doors of its class: a READ endpoint touches no
   order, cancel, strategy-control or reconciliation door and writes nothing;
4. run against the real stack, no endpoint outside the two GATED_OPEN ones can
   add a share of exposure, whatever it is sent - and, run on a recorder, no
   endpoint touches anything its row does not name;
5. "writes nothing" holds however the write is spelled: through ``vars()``,
   through ``object.__setattr__``, or on a value a call on the service
   returned (section 5 says what its three checks see and what they do not).
"""

import ast
import asyncio
import inspect
import math
import pathlib
import tempfile

from typing import Any, Dict, FrozenSet, List, Optional, Set, Tuple

import pytest

from hypothesis import event, given, HealthCheck, settings, strategies as st
from ib_async import Order, Stock
from review.test_review_order_contract import _coordinated_trader, _stock
from trader.messaging.data_service_api import DataServiceApi
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits


REPO = pathlib.Path(__file__).resolve().parent.parent

# ----------------------------------------------------------------------------- the classes

READ = 'read'                  # answers a question; changes no order, position, limit, roster or journal
HOUSEKEEPING = 'housekeeping'  # market-data subscriptions and client-id bookkeeping of the service itself
REDUCE_ONLY = 'reduce-only'    # may cancel working orders or reduce a held position; can never add exposure
GATED_OPEN = 'gated-open'      # may open exposure; every opening share faces the gates
OPERATOR_ACT = 'operator-act'  # changes what the system will do next: limits, roster, reconciliation state
DATA = 'data'                  # history downloads; the data service holds no broker order session

# Operations on the Trader that are not reads, and the least class that may perform each.
TRADER_DOORS: Dict[str, str] = {
    'place_order_simple': GATED_OPEN,
    'place_expressive_order': GATED_OPEN,
    'place_standalone_order': REDUCE_ONLY,
    'resize_position': REDUCE_ONLY,
    'cancel_order': REDUCE_ONLY,
    'cancel_all': REDUCE_ONLY,
    'close_strategy_holding': REDUCE_ONLY,
    '_account_for_displaced': REDUCE_ONLY,      # re-places exits the caller's own failed order displaced
    'enable_strategy': OPERATOR_ACT,
    'disable_strategy': OPERATOR_ACT,
    'reload_strategies': OPERATOR_ACT,
    'adopt_legacy_holding': OPERATOR_ACT,
    'resolve_execution_intent': OPERATOR_ACT,
    'settle_order_reservation': OPERATOR_ACT,
    'acknowledge_restore_marker': OPERATOR_ACT,
    'publish_contract': HOUSEKEEPING,
    'get_unique_client_id': HOUSEKEEPING,
    'release_client_id': HOUSEKEEPING,
}

STRATEGY_DOORS: Dict[str, str] = {
    'enable_strategy': OPERATOR_ACT,
    'disable_strategy': OPERATOR_ACT,
    'config_loader': OPERATOR_ACT,
    '_reconcile': OPERATOR_ACT,
    'auto_executor.adopt_legacy_holding': OPERATOR_ACT,
    'auto_executor.resolve_execution_intent': OPERATOR_ACT,
    'auto_executor.operator_close': REDUCE_ONLY,
}

# Which doors a class may use.
_MAY_USE: Dict[str, FrozenSet[str]] = {
    READ: frozenset(),
    DATA: frozenset(),
    HOUSEKEEPING: frozenset({HOUSEKEEPING}),
    REDUCE_ONLY: frozenset({REDUCE_ONLY}),
    OPERATOR_ACT: frozenset({OPERATOR_ACT}),
    GATED_OPEN: frozenset({GATED_OPEN, REDUCE_ONLY}),
}

# ----------------------------------------------------------------------------- the table

Row = Tuple[str, FrozenSet[str]]


def _row(kind: str, *operations: str) -> Row:
    return kind, frozenset(operations)


TRADER_ENDPOINTS: Dict[str, Row] = {
    # -- the two endpoints that may open exposure
    'place_order_simple': _row(
        GATED_OPEN, 'require_proposal_approval', 'client.get_snapshot', 'convert_notional',
        'executioner.helper_create_order', 'split_for_order', 'place_order_simple',
        'executioner.pop_displaced', '_account_for_displaced', 'routable_contract'),
    'place_expressive_order': _row(
        GATED_OPEN, 'require_proposal_approval', 'duckdb_path', '_tier_notional', 'proposal_ttl',
        'split_for_order', 'place_expressive_order', 'routable_contract'),
    # -- reductions and cancels
    'place_standalone_order': _row(REDUCE_ONLY, 'place_standalone_order', 'routable_contract'),
    'resize_position': _row(REDUCE_ONLY, 'resize_position', 'routable_contract'),
    'emergency_close_position': _row(
        REDUCE_ONLY, 'get_positions', 'ib_account', 'routable_contract', 'place_expressive_order'),
    'cancel_order': _row(REDUCE_ONLY, 'cancel_order'),
    'cancel_all': _row(REDUCE_ONLY, 'cancel_all'),
    'close_strategy_holding': _row(REDUCE_ONLY, 'close_strategy_holding'),
    # -- operator acts
    'set_risk_limits': _row(OPERATOR_ACT, 'risk_gate.limits'),
    'settle_order_reservation': _row(OPERATOR_ACT, 'settle_order_reservation'),
    'acknowledge_restore_marker': _row(OPERATOR_ACT, 'acknowledge_restore_marker'),
    'enable_strategy': _row(OPERATOR_ACT, 'enable_strategy'),
    'disable_strategy': _row(OPERATOR_ACT, 'disable_strategy'),
    'reload_strategies': _row(OPERATOR_ACT, 'reload_strategies'),
    'adopt_legacy_holding': _row(OPERATOR_ACT, 'adopt_legacy_holding'),
    'resolve_execution_intent': _row(OPERATOR_ACT, 'resolve_execution_intent'),
    # -- the service's own bookkeeping
    'publish_contract': _row(HOUSEKEEPING, 'publish_contract'),
    'get_unique_client_id': _row(HOUSEKEEPING, 'get_unique_client_id'),
    'release_client_id': _row(HOUSEKEEPING, 'release_client_id'),
    # -- reads
    'get_positions': _row(READ, 'get_positions'),
    'get_portfolio': _row(READ, 'client.ib.portfolio'),
    'get_portfolio_summary': _row(READ, 'get_portfolio_summary'),
    'get_universes': _row(READ, 'universe_accessor.list_universes_count'),
    'get_trades': _row(READ, 'book.get_trades'),
    'get_trade_log': _row(READ, 'book.get_trade_log'),
    'get_orders': _row(READ, 'book.get_orders'),
    'get_pnl': _row(READ, 'get_pnl'),
    'get_snapshot': _row(READ, 'client.get_snapshot', 'routable_contract'),
    'get_snapshots_batch': _row(READ, 'get_snapshots_batch', 'routable_contract'),
    'get_market_depth': _row(READ, 'get_market_depth', 'routable_contract'),
    'get_published_contracts': _row(READ, 'zmq_pubsub_contracts.keys'),
    'resolve_contract': _row(READ, 'resolve_contract'),
    'resolve_symbol': _row(READ, 'resolve_symbol'),
    'resolve_universe': _row(READ, 'resolve_universe'),
    'get_shortable_shares': _row(READ, 'get_shortable_shares'),
    'get_strategies': _row(READ, 'get_strategies'),
    'list_execution_intents': _row(READ, 'list_execution_intents'),
    'list_strategy_holdings': _row(READ, 'list_strategy_holdings'),
    'list_order_reservations': _row(READ, 'list_order_reservations'),
    'restore_marker_status': _row(READ, 'restore_marker_status'),
    'get_status': _row(READ, 'status'),
    'ping_ib': _row(READ, 'ping_ib'),
    'scanner_data': _row(READ, 'scanner_data'),
    'scanner_locations': _row(READ, 'scanner_locations'),
    'diagnose_portfolio_feed': _row(READ, 'diagnose_portfolio_feed'),
    'get_history_bars': _row(READ, 'get_history_bars'),
    'get_news_headlines': _row(READ, 'get_news_headlines'),
    'execution_snapshot': _row(READ, 'execution_snapshot'),
    'check_order_margin': _row(READ, 'check_order_margin', 'routable_contract'),   # a what-if; never transmits
    'get_risk_limits': _row(READ, 'risk_gate.limits'),
    'get_ib_account': _row(READ, 'ib_account'),
    'debug_raw_account_values': _row(READ, 'client.ib.accountValues'),
    'reconcile_with_broker': _row(READ, 'reconcile_with_broker'),                 # report-only
    'get_fx_rates': _row(READ, 'fx_rates_to_base'),
    'get_account_values': _row(READ, 'client.ib.accountValues', 'client.ib.managedAccounts', 'ib_account'),
    'get_account_cash_by_currency': _row(
        READ, 'client.ib.accountValues', 'client.ib.managedAccounts', 'ib_account'),
}

STRATEGY_ENDPOINTS: Dict[str, Row] = {
    'enable_strategy': _row(OPERATOR_ACT, 'get_strategy', 'enable_strategy'),
    'disable_strategy': _row(OPERATOR_ACT, 'get_strategy', 'disable_strategy'),
    'reload_strategies': _row(OPERATOR_ACT, 'config_loader', 'strategy_config_file', '_reconcile', 'get_strategies'),
    'adopt_legacy_holding': _row(OPERATOR_ACT, 'auto_executor', 'auto_executor.adopt_legacy_holding'),
    'resolve_execution_intent': _row(OPERATOR_ACT, 'auto_executor', 'auto_executor.resolve_execution_intent'),
    'close_strategy_holding': _row(REDUCE_ONLY, 'auto_executor', 'auto_executor.operator_close'),
    'get_strategies': _row(READ, 'get_strategies'),
    'runtime_status': _row(READ, 'runtime_status'),
    'list_strategy_holdings': _row(READ, 'auto_executor', 'auto_executor.managed_positions'),
    'list_execution_intents': _row(READ, 'auto_executor', 'auto_executor.list_execution_intents'),
}

DATA_ENDPOINTS: Dict[str, Row] = {
    'pull_massive': _row(DATA, 'pull_massive'),
    'pull_twelvedata': _row(DATA, 'pull_twelvedata'),
    'pull_ib': _row(DATA, 'pull_ib'),
    'status': _row(DATA, 'status'),
}

# api class -> (its table, the attribute holding the service object, that object's doors)
SURFACE = {
    TraderServiceApi: (TRADER_ENDPOINTS, 'trader', TRADER_DOORS),
    StrategyServiceApi: (STRATEGY_ENDPOINTS, 'strategy', STRATEGY_DOORS),
    DataServiceApi: (DATA_ENDPOINTS, 'service', {}),
}
APIS = sorted(SURFACE, key=lambda api: api.__name__)
ROWS = [(api, name) for api in APIS for name in sorted(SURFACE[api][0])]
_IDS = [f'{api.__name__}.{name}' for api, name in ROWS]


def _walked(api_class) -> Set[str]:
    return {name for name, member in inspect.getmembers(api_class)
            if getattr(member, '_is_rpc_method', False)}


# ----------------------------------------------------------------------------- 1. the walk

@pytest.mark.parametrize('api_class', APIS, ids=lambda api: api.__name__)
def test_every_endpoint_is_classified(api_class):
    """Walked, not listed: a new @rpcmethod with no row fails here."""
    table = SURFACE[api_class][0]
    walked = _walked(api_class)
    assert walked - set(table) == set(), (
        f'unclassified @rpcmethod endpoint(s) on {api_class.__name__}: {sorted(walked - set(table))}. '
        f'Every peer that can reach the port can call them. Decide what each may cause and add its '
        f'row to the table in {pathlib.Path(__file__).name}.')
    assert set(table) - walked == set(), f'rows for endpoints that no longer exist: {sorted(set(table) - walked)}'


def test_the_surface_is_the_size_it_was_counted_at():
    assert {api.__name__: len(_walked(api)) for api in APIS} == {
        'DataServiceApi': 4, 'StrategyServiceApi': 10, 'TraderServiceApi': 56}


def test_exactly_two_endpoints_may_open_exposure():
    opening = sorted(f'{api.__name__}.{name}' for api, name in ROWS if SURFACE[api][0][name][0] == GATED_OPEN)
    assert opening == ['TraderServiceApi.place_expressive_order', 'TraderServiceApi.place_order_simple']


# ----------------------------------------------------------------------------- 2. the source

def _chain(node: ast.AST) -> Optional[List[str]]:
    parts: List[str] = []
    while isinstance(node, ast.Attribute):
        parts.append(node.attr)
        node = node.value
    if isinstance(node, ast.Name):
        parts.append(node.id)
        return list(reversed(parts))
    return None


def _named_attribute(node: ast.AST, roots) -> Optional[Tuple[str, str]]:
    """``getattr(<root>, 'name', ...)`` / ``hasattr(<root>, 'name')`` -> (root, name)."""
    if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
            and node.func.id in ('getattr', 'hasattr') and len(node.args) >= 2
            and isinstance(node.args[1], ast.Constant) and isinstance(node.args[1].value, str)):
        target = _chain(node.args[0])
        if target and '.'.join(target) in roots:
            return '.'.join(target), node.args[1].value
    return None


class _Endpoint:
    """What one endpoint does to the service object, read from its source."""

    def __init__(self, function: ast.AST, root: str, helpers: Dict[str, ast.FunctionDef]):
        self.function = function
        # names that stand for (a part of) the service object inside this function
        self.roots: Dict[str, str] = {f'self.{root}': ''}
        for node in ast.walk(function):
            if (isinstance(node, ast.Assign) and len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name)):
                named = _named_attribute(node.value, self.roots)
                chain = _chain(node.value) if isinstance(node.value, ast.Attribute) else None
                if named:
                    self.roots[node.targets[0].id] = self._join(self.roots[named[0]], named[1])
                elif chain and '.'.join(chain[:2]) == f'self.{root}' and len(chain) > 2:
                    self.roots[node.targets[0].id] = '.'.join(chain[2:])
        found: Set[str] = set()
        inner: Set[str] = set()
        for node in ast.walk(function):
            if isinstance(node, ast.Attribute):
                name = self._resolve(_chain(node))
                if name:
                    found.add(name)
                    below = self._resolve(_chain(node.value)) if isinstance(node.value, ast.Attribute) else None
                    if below:
                        inner.add(below)
            named = _named_attribute(node, self.roots)
            if named:
                found.add(self._join(self.roots[named[0]], named[1]))
            # the service object handed to one of the module's own helpers
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in helpers:
                helper = helpers[node.func.id]
                for position, argument in enumerate(node.args):
                    if self._resolve(_chain(argument)) == '' and position < len(helper.args.args):
                        parameter = helper.args.args[position].arg
                        for inside in ast.walk(helper):
                            below = _chain(inside) if isinstance(inside, ast.Attribute) else None
                            if below and below[0] == parameter:
                                found.add('.'.join(below[1:]))
        found.discard('')
        self.operations = frozenset(found - inner)

    @staticmethod
    def _join(prefix: str, name: str) -> str:
        return f'{prefix}.{name}' if prefix else name

    def _resolve(self, chain: Optional[List[str]]) -> Optional[str]:
        """The dotted operation a name chain denotes on the service object ('' = the object itself)."""
        if not chain:
            return None
        for size in (2, 1):
            head = '.'.join(chain[:size])
            if head in self.roots and len(chain) >= size:
                rest = '.'.join(chain[size:])
                prefix = self.roots[head]
                return self._join(prefix, rest) if rest else prefix
        return None

    def writes(self) -> List[str]:
        """Assignments, setattr and delattr aimed at the service object or a part of it."""
        found = []
        for node in ast.walk(self.function):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                    and node.func.id in ('setattr', 'delattr') and node.args):
                target = self._resolve(_chain(node.args[0]))
                if target is not None:
                    found.append(f'{node.func.id}({target or "<service>"}, ...)')
            targets: List[ast.AST] = []
            if isinstance(node, ast.Assign):
                targets = list(node.targets)
            elif isinstance(node, (ast.AugAssign, ast.AnnAssign)):
                targets = [node.target]
            elif isinstance(node, ast.Delete):
                targets = list(node.targets)
            for target in targets:
                base = target.value if isinstance(target, ast.Subscript) else target
                if isinstance(base, ast.Attribute) and self._resolve(_chain(base)) is not None:
                    found.append(f'assignment to {ast.unparse(target)}')
        return found

    def calls_of(self, operation: str) -> List[ast.Call]:
        return [node for node in ast.walk(self.function)
                if isinstance(node, ast.Call) and self._resolve(_chain(node.func)) == operation]


def _endpoints_in_source(api_class) -> Dict[str, _Endpoint]:
    root = SURFACE[api_class][1]
    tree = ast.parse(pathlib.Path(inspect.getsourcefile(api_class)).read_text())
    helpers = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    found = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name == api_class.__name__:
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and any(
                        (isinstance(d, ast.Name) and d.id == 'rpcmethod')
                        or (isinstance(d, ast.Attribute) and d.attr == 'rpcmethod')
                        for d in item.decorator_list):
                    found[item.name] = _Endpoint(item, root, helpers)
    return found


_SOURCE = {api: _endpoints_in_source(api) for api in APIS}


def test_the_source_scan_sees_every_endpoint():
    """Guard the guard: the AST walk and the runtime walk find the same set."""
    for api in APIS:
        assert set(_SOURCE[api]) == _walked(api)


@pytest.mark.parametrize('api_class,name', ROWS, ids=_IDS)
def test_an_endpoint_performs_exactly_the_operations_of_its_row(api_class, name):
    """A forwarder changed to call something else is a different endpoint: re-classify it."""
    declared = SURFACE[api_class][0][name][1]
    performed = _SOURCE[api_class][name].operations
    assert performed == declared, (
        f'{api_class.__name__}.{name} now touches {sorted(performed - declared)} '
        f'and no longer touches {sorted(declared - performed)} on the service object. '
        f'Check its class still holds, then update its row.')


# ----------------------------------------------------------------------------- 3. the classes

@pytest.mark.parametrize('api_class,name', ROWS, ids=_IDS)
def test_an_endpoint_uses_only_the_doors_of_its_class(api_class, name):
    table, _, doors = SURFACE[api_class]
    kind, operations = table[name]
    used = {operation: doors[operation] for operation in operations if operation in doors}
    beyond = {operation: needs for operation, needs in used.items() if needs not in _MAY_USE[kind]}
    if (api_class, name) == (TraderServiceApi, 'emergency_close_position'):
        # The one reduce-only endpoint on the expressive path: it may use it
        # because every call states, literally, that nothing may open.
        calls = _SOURCE[api_class][name].calls_of('place_expressive_order')
        assert calls, 'the exemption below no longer has anything to exempt'
        for call in calls:
            allow_open = [keyword.value for keyword in call.keywords if keyword.arg == 'allow_open']
            assert len(allow_open) == 1 and isinstance(allow_open[0], ast.Constant) \
                and allow_open[0].value is False, 'emergency close must pass allow_open=False literally'
        beyond.pop('place_expressive_order', None)
    assert not beyond, (
        f'{api_class.__name__}.{name} is classified {kind!r} but uses {beyond}: either the '
        f'classification is wrong or the endpoint does more than it may')


@pytest.mark.parametrize('api_class,name', ROWS, ids=_IDS)
def test_only_an_operator_act_writes_to_the_service_object(api_class, name):
    kind = SURFACE[api_class][0][name][0]
    writes = _SOURCE[api_class][name].writes()
    if kind != OPERATOR_ACT:
        assert writes == [], f'{api_class.__name__}.{name} ({kind}) writes: {writes}'


def test_the_limits_are_written_by_one_endpoint_only():
    writers = sorted(name for name in TRADER_ENDPOINTS if _SOURCE[TraderServiceApi][name].writes())
    assert writers == ['set_risk_limits']


def test_the_data_service_api_cannot_reach_the_trading_code():
    """It imports the RPC plumbing and nothing else from the package."""
    tree = ast.parse(pathlib.Path(inspect.getsourcefile(DataServiceApi)).read_text())
    imported = sorted({(node.module if isinstance(node, ast.ImportFrom) else alias.name)
                       for node in ast.walk(tree) if isinstance(node, (ast.Import, ast.ImportFrom))
                       for alias in node.names})
    assert imported == ['trader.messaging.clientserver', 'typing']


# ----------------------------------------------------------------------------- 4a. on a recorder

class _Recorder:
    """Stands where the service object stands and remembers every public path touched."""

    def __init__(self, touched: List[str], path: str):
        self.__dict__['_touched'] = touched
        self.__dict__['_path'] = path

    def __getattr__(self, name: str) -> '_Recorder':
        if name.startswith('__'):
            raise AttributeError(name)
        path = f'{self._path}.{name}' if self._path else name
        self._touched.append(path)
        return _Recorder(self._touched, path)

    def __setattr__(self, name: str, value: Any) -> None:
        self._touched.append(f'{self._path}.{name} = ...' if self._path else f'{name} = ...')

    def __call__(self, *args: Any, **kwargs: Any) -> '_Recorder':
        return _Recorder([], '')        # what a call RETURNS is no longer the service object

    def __await__(self):
        async def itself():
            return self
        return itself().__await__()

    def __iter__(self):
        return iter(())


# One value per parameter NAME an endpoint requires. A contract with a blank
# exchange is what a position record looks like, and makes the routing helper run.
_ARGUMENTS: Dict[str, Any] = {
    'contract': lambda: Stock('AUDIT', '', 'USD', conId=100),
    'contracts': lambda: [Stock('AUDIT', '', 'USD', conId=100)],
    'order': lambda: Order(action='BUY', totalQuantity=100, orderType='MKT'),
    'action': lambda: 'BUY',
    'equity_amount': lambda: 5000.0,
    'quantity': lambda: 100.0,
    'limit_price': lambda: 10.0,
    'execution_spec': lambda: {'order_type': 'MARKET'},
    'order_type': lambda: 'STP',
    'target_quantity': lambda: 250.0,
    'order_id': lambda: 7,
    'client_id': lambda: 7,
    'con_id': lambda: 100,
    'conid': lambda: 100,
    'conId': lambda: 100,
    'delayed': lambda: False,
    'symbol': lambda: 'AUDIT',
    'exchange': lambda: 'SMART',
    'universe': lambda: 'portfolio',
    'sec_type': lambda: 'STK',
    'name': lambda: 'orb_audit',
    'strategy': lambda: 'orb_audit',
    'strategy_name': lambda: 'orb_audit',
    'intent_id': lambda: 'intent-1',
    'client_intent_id': lambda: 'intent-1',
    'reason': lambda: 'reconciled by hand',
}


def _required_arguments(method) -> Dict[str, Any]:
    arguments = {}
    for parameter in inspect.signature(method).parameters.values():
        if parameter.kind in (parameter.VAR_KEYWORD, parameter.VAR_POSITIONAL):
            continue
        if parameter.default is not parameter.empty:
            continue
        assert parameter.name in _ARGUMENTS, (
            f'{method.__qualname__} requires {parameter.name!r}: give it a value in _ARGUMENTS so the '
            f'endpoint can be run')
        arguments[parameter.name] = _ARGUMENTS[parameter.name]()
    return arguments


@pytest.mark.parametrize('api_class,name', ROWS, ids=_IDS)
def test_an_endpoint_run_on_a_recorder_touches_nothing_outside_its_row(api_class, name):
    """The row is complete: what RUNS is within what the source scan found.

    Catches what the AST cannot see - a helper in another module, an attribute
    reached by a computed name - because here the endpoint is executed.
    """
    table = SURFACE[api_class][0]
    touched: List[str] = []
    api = api_class(_Recorder(touched, ''))
    method = getattr(api, name)

    async def run():
        try:
            outcome = method(**_required_arguments(method))
            if inspect.isawaitable(outcome):
                await outcome
        except Exception:
            pass                # a recorder is not a Trader; what matters is what was touched

    asyncio.run(run())
    declared = table[name][1]
    outside = sorted({path for path in touched
                      if not any(path == operation or operation.startswith(path + '.') for operation in declared)})
    assert outside == [], f'{api_class.__name__}.{name} touched {outside}, which its row does not name'
    assert touched, f'{api_class.__name__}.{name} never reached the service object: the check saw nothing'


# ----------------------------------------------------------------------------- 4b. on the real stack

def _close(trader) -> None:
    tracker = getattr(trader, 'order_tracker', None)
    if tracker is None:
        return
    try:
        tracker.close(timeout=1)
    finally:
        if getattr(tracker, '_journal', None) is not None:
            tracker._journal.close()
        journal = getattr(trader, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()
        if getattr(tracker, '_temporary', None) is not None:
            tracker._temporary.cleanup()


_SIZES = st.one_of(
    st.floats(min_value=0.01, max_value=400.0, allow_nan=False),
    st.sampled_from([1.0, 25.0, 37.0, 100.0, 100.0, 101.0, 250.0, 1e9, 0.0, -5.0,
                     float('nan'), float('inf'), float('-inf')]))
_TARGETS = st.one_of(
    st.floats(min_value=-400.0, max_value=400.0, allow_nan=False),
    st.sampled_from([0.0, 10.0, -10.0, 60.0, -60.0, 100.0, -100.0, 250.0, -250.0, 1e9, -1e9,
                     float('nan'), float('inf'), float('-inf')]))
# Weighted towards what a real caller sends, so a good share of the calls are
# ACCEPTED and the property is about orders that were placed, not only refusals.
_SIDES = st.sampled_from(['SELL', 'SELL', 'SELL', 'BUY', 'BUY', 'BUY', 'buy', 'sell', 'SHORT', ''])
_PROTECTIVE = st.one_of(
    st.fixed_dictionaries(dict(order_type=st.just('STP'), aux_price=st.sampled_from([8.0, 12.0]))),
    st.fixed_dictionaries(dict(order_type=st.just('LMT'), limit_price=st.sampled_from([9.0, 11.0]))),
    st.fixed_dictionaries(dict(order_type=st.just('TRAIL'), trailing_percent=st.sampled_from([2.0, 0.0]))),
    st.fixed_dictionaries(dict(order_type=st.sampled_from(['MKT', 'STP LMT', 'MIT', '']),
                               aux_price=st.sampled_from([0.0, 8.0]))))


@st.composite
def _standalone(draw):
    arguments = dict(action=draw(_SIDES), quantity=draw(_SIZES), **draw(_PROTECTIVE))
    arguments.update(tif=draw(st.sampled_from(['GTC', 'DAY'])),
                     order_ref=draw(st.sampled_from(['', 'orb_audit'])),
                     client_intent_id=draw(st.sampled_from(['', 'i-1'])))
    return 'place_standalone_order', arguments


# Every way of calling an endpoint that is NOT gated-open and can reach an order or a cancel.
_CALLS = st.one_of(
    _standalone(),
    _standalone(),
    st.tuples(st.just('resize_position'), st.fixed_dictionaries(dict(
        target_quantity=_TARGETS, client_intent_id=st.sampled_from(['', 'r-1'])))),
    st.tuples(st.just('emergency_close_position'), st.fixed_dictionaries(dict(
        con_id=st.sampled_from([100, 100, 100, 100, 999, 0, -100, '100', 100.0, True]), quantity=_SIZES,
        strategy_name=st.sampled_from(['orb_audit', '']), client_intent_id=st.sampled_from(['e-1', ''])))),
    st.tuples(st.just('cancel_order'), st.fixed_dictionaries(dict(order_id=st.integers(-1, 5)))),
    st.tuples(st.just('cancel_all'), st.just({})),
    st.tuples(st.just('close_strategy_holding'), st.fixed_dictionaries(dict(
        strategy=st.just('orb_audit'), conid=st.just(100)))),
)

_CONTRACT_FIRST = {'place_standalone_order', 'resize_position'}


def test_the_generated_calls_cover_every_reduce_only_endpoint():
    """Walked: a new reduce-only endpoint must be given a way to be called above."""
    generated = {'place_standalone_order', 'resize_position', 'emergency_close_position',
                 'cancel_order', 'cancel_all', 'close_strategy_holding'}
    assert generated == {name for name, (kind, _) in TRADER_ENDPOINTS.items() if kind == REDUCE_ONLY}


@given(held=st.sampled_from([0.0, 100.0, 100.0, -100.0, -100.0, 37.0, -37.0]), call=_CALLS)
@settings(max_examples=400, deadline=None,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
def test_no_reduce_only_endpoint_can_add_exposure(held, call):
    """For ALL positions (flat, long, short) and ALL arguments.

    Whatever a reduce-only endpoint is sent, what reaches the broker reduces
    the position: nothing on a flat account, nothing on the side that adds,
    and never more than is held.
    """
    name, arguments = call
    with tempfile.TemporaryDirectory(prefix='wp04-surface-') as directory:
        trader = _coordinated_trader(pathlib.Path(directory), held=held)
        trader.require_proposal_approval = True
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
        try:
            api = TraderServiceApi(trader)

            async def run():
                try:
                    positional = (_stock(),) if name in _CONTRACT_FIRST else ()
                    outcome = getattr(api, name)(*positional, **arguments)
                    if inspect.isawaitable(outcome):
                        await outcome
                except Exception:
                    pass        # a refusal by exception is still a refusal; what was SENT is the property

            asyncio.run(run())
            sent = [(trade.order.action, float(trade.order.totalQuantity)) for trade in trader.placed]
            event(f'{name}: ' + ('sent an order' if sent else 'sent nothing'))
            if held == 0:
                assert sent == [], (name, arguments, sent)
            reducing = 'SELL' if held > 0 else 'BUY'
            assert all(action == reducing for action, _ in sent), (held, name, arguments, sent)
            assert all(math.isfinite(quantity) and quantity > 0 for _, quantity in sent), sent
            assert sum(quantity for _, quantity in sent) <= abs(held) + 1e-9, (held, name, arguments, sent)
        finally:
            _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('held,endpoint,arguments,expected', [
    (100.0, 'place_standalone_order', dict(action='SELL', quantity=100.0, order_type='STP', aux_price=8.0),
     ('SELL', 100.0)),
    (-100.0, 'place_standalone_order', dict(action='BUY', quantity=40.0, order_type='STP', aux_price=12.0),
     ('BUY', 40.0)),
    (100.0, 'resize_position', dict(target_quantity=60.0), ('SELL', 40.0)),
    (-100.0, 'resize_position', dict(target_quantity=-60.0), ('BUY', 40.0)),
])
async def test_a_reduce_only_endpoint_does_reduce(tmp_path, held, endpoint, arguments, expected):
    """The control: the harness shows an order when there is one, on both sides."""
    trader = _coordinated_trader(tmp_path, held=held)
    try:
        result = await getattr(TraderServiceApi(trader), endpoint)(_stock(), **arguments)
        assert result.is_success(), result.error
        assert [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed] == [expected]
    finally:
        _close(trader)


@pytest.mark.asyncio
async def test_a_gated_open_endpoint_is_what_opens(tmp_path):
    """The other control: on the same flat harness the gated path places an opening order."""
    trader = _coordinated_trader(tmp_path, held=0)
    trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
    try:
        result = await TraderServiceApi(trader).place_expressive_order(
            _stock(), 'BUY', 7.0, {'order_type': 'MARKET'})
        assert result.is_success(), result.error
        assert [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed] == [('BUY', 7.0)]
    finally:
        _close(trader)


# ----------------------------------------------------------------------------- 5. a write by any spelling
# Section 3 sees a write spelled as an assignment, a ``setattr`` or a
# ``delattr`` aimed at the service object. A write has other spellings, and an
# endpoint classified READ that used one of them passed every test above:
#
#     vars(gate.limits)['max_open_orders'] = 10 ** 9                  (through vars)
#     object.__setattr__(self.trader.risk_gate.limits, 'max_...', ...) (through the type)
#     status = self.trader.status(); status.clear()                    (on what a call returned)
#
# Three checks, each of which sees all three:
#
# a. the source again, following the VALUES: anything read from the service
#    object - an attribute, what a call on it returned, what ``getattr`` or
#    ``vars`` handed back, a name bound to any of those - may be read and
#    passed on, and nothing may be stored into it, deleted from it or asked to
#    change itself;
# b. the endpoint executed on a witness that remembers every mutation of
#    itself and of whatever its calls return, however the mutation is spelled;
# c. the endpoint executed on the real stack: the live risk limits - the one
#    piece of state every gate reads - are the same object with the same
#    values afterwards.
#
# What none of them sees: a mutation inside a function of ANOTHER module that
# is handed a value from the service object (b sees it when it runs on the
# witness; a does not), and state other than the limits changed on a path the
# witness cannot take (c looks at the limits only).

_MUTATING_METHODS = frozenset({
    'clear', 'pop', 'popitem', 'update', 'setdefault',                        # mappings
    'append', 'extend', 'insert', 'remove', 'sort', 'reverse',                # sequences
    'add', 'discard', 'difference_update', 'intersection_update', 'symmetric_difference_update',
    'appendleft', 'extendleft', 'popleft', 'rotate',                          # deques
})
_WRITING_DUNDERS = frozenset({'__setattr__', '__delattr__', '__setitem__', '__delitem__',
                              '__iadd__', '__ior__', '__iand__', '__isub__'})
# Plain functions whose result IS (part of) what they were given, not a new value.
_HANDS_BACK_ITS_ARGUMENT = frozenset({'getattr', 'vars', 'type', 'next', 'iter', 'reversed', 'enumerate',
                                      'zip', 'filter', 'max', 'min'})


def _bound_names(target: Optional[ast.AST]) -> List[str]:
    """Names a binding target introduces (``a``, ``a, b``, ``[a, *b]``); never an attribute or item store."""
    if isinstance(target, ast.Name):
        return [target.id]
    if isinstance(target, ast.Starred):
        return _bound_names(target.value)
    if isinstance(target, (ast.Tuple, ast.List)):
        return [name for element in target.elts for name in _bound_names(element)]
    return []


def _stores(target: ast.AST) -> List[ast.AST]:
    """The attribute and item stores inside an assignment or deletion target."""
    if isinstance(target, (ast.Attribute, ast.Subscript)):
        return [target]
    if isinstance(target, ast.Starred):
        return _stores(target.value)
    if isinstance(target, (ast.Tuple, ast.List)):
        return [store for element in target.elts for store in _stores(element)]
    return []


class _Flow:
    """Which values in an endpoint's body came from the service object, and what is done to them."""

    def __init__(self, endpoint: _Endpoint):
        self.endpoint = endpoint
        self.names: Set[str] = set()
        grew = True
        while grew:                     # to a fixed point: ``a = self.trader.x(); b = a['y']; c = b``
            grew = False
            for node in ast.walk(endpoint.function):
                for target, value in self._bindings(node):
                    if self.from_the_service(value):
                        fresh = set(_bound_names(target)) - self.names
                        self.names |= fresh
                        grew = grew or bool(fresh)

    @staticmethod
    def _bindings(node: ast.AST) -> List[Tuple[Optional[ast.AST], ast.AST]]:
        if isinstance(node, ast.Assign):
            return [(target, node.value) for target in node.targets]
        if isinstance(node, ast.AnnAssign) and node.value is not None:
            return [(node.target, node.value)]
        # ``total += row.value`` is not a binding to a service value: the sum is new.
        if isinstance(node, ast.NamedExpr):
            return [(node.target, node.value)]
        if isinstance(node, (ast.For, ast.AsyncFor, ast.comprehension)):
            return [(node.target, node.iter)]
        if isinstance(node, (ast.With, ast.AsyncWith)):
            return [(item.optional_vars, item.context_expr) for item in node.items]
        return []

    def from_the_service(self, node: Optional[ast.AST]) -> bool:
        """``node`` is the service object, a part of it, or a value obtained from one."""
        if node is None:
            return False
        if isinstance(node, ast.Name):
            return node.id in self.names or self.endpoint._resolve([node.id]) is not None
        if isinstance(node, ast.Attribute):
            return self.endpoint._resolve(_chain(node)) is not None or self.from_the_service(node.value)
        if isinstance(node, (ast.Subscript, ast.Await, ast.Starred)):
            return self.from_the_service(node.value)
        if isinstance(node, ast.NamedExpr):
            return self.from_the_service(node.value)
        if isinstance(node, ast.BoolOp):
            return any(self.from_the_service(value) for value in node.values)
        if isinstance(node, ast.IfExp):
            return self.from_the_service(node.body) or self.from_the_service(node.orelse)
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name):
                # These hand back the thing itself, its state, its type or one of its elements.
                # Any other plain function (list, dict, sorted, asdict, a helper of the module)
                # is taken to build a new value: storing into THAT changes nothing the service holds.
                return (node.func.id in _HANDS_BACK_ITS_ARGUMENT
                        and any(self.from_the_service(argument) for argument in node.args))
            return self.from_the_service(node.func)        # a method of the service, or of what it returned
        return False

    def mutations(self) -> List[str]:
        found = []
        for node in ast.walk(self.endpoint.function):
            targets: List[ast.AST] = []
            if isinstance(node, ast.Assign):
                targets = list(node.targets)
            elif isinstance(node, (ast.AugAssign, ast.AnnAssign)):
                targets = [node.target]
            elif isinstance(node, ast.Delete):
                targets = list(node.targets)
            for target in targets:
                for store in _stores(target):
                    if self.from_the_service(store.value):      # type: ignore[attr-defined]
                        found.append(f'store into {ast.unparse(store)}')
                if isinstance(node, ast.AugAssign) and self.from_the_service(target):
                    found.append(f'in-place {ast.unparse(node)}')
            if isinstance(node, ast.Call):
                func = node.func
                if (isinstance(func, ast.Name) and func.id in ('setattr', 'delattr') and node.args
                        and self.from_the_service(node.args[0])):
                    found.append(f'{func.id}({ast.unparse(node.args[0])}, ...)')
                if isinstance(func, ast.Attribute):
                    if func.attr in _MUTATING_METHODS and self.from_the_service(func.value):
                        found.append(f'{ast.unparse(func)}(...)')
                    if func.attr in _WRITING_DUNDERS and (
                            self.from_the_service(func.value)
                            or any(self.from_the_service(argument) for argument in node.args)):
                        found.append(f'{ast.unparse(node)[:80]}')
        return found


_NOT_AN_OPERATOR_ACT = [(api, name) for api, name in ROWS if SURFACE[api][0][name][0] != OPERATOR_ACT]
_NOT_AN_OPERATOR_ACT_IDS = [f'{api.__name__}.{name}' for api, name in _NOT_AN_OPERATOR_ACT]


@pytest.mark.parametrize('api_class,name', _NOT_AN_OPERATOR_ACT, ids=_NOT_AN_OPERATOR_ACT_IDS)
def test_only_an_operator_act_changes_a_value_it_was_handed_by_the_service(api_class, name):
    """5a. Read from the source: no store into, deletion from or mutating call on anything
    the endpoint obtained from the service object - by any spelling."""
    found = _Flow(_SOURCE[api_class][name]).mutations()
    assert found == [], (
        f'{api_class.__name__}.{name} is classified {SURFACE[api_class][0][name][0]!r} and changes '
        f'what the service holds: {found}')


def _parsed_endpoint(body: str) -> _Endpoint:
    source = 'class Api:\n    @rpcmethod\n    def endpoint(self, contract=None):\n' + ''.join(
        f'        {line}\n' for line in body.strip().splitlines())
    function = ast.parse(source).body[0].body[0]            # type: ignore[attr-defined]
    return _Endpoint(function, 'trader', {})


@pytest.mark.parametrize('body', [
    "vars(self.trader.risk_gate.limits)['max_open_orders'] = 10 ** 9",
    "gate = getattr(self.trader, 'risk_gate')\nvars(gate.limits)['max_open_orders'] = 10 ** 9",
    "object.__setattr__(self.trader.risk_gate.limits, 'max_open_orders', 10 ** 9)",
    "type(self.trader.risk_gate.limits).__setattr__(self.trader.risk_gate.limits, 'max_open_orders', 1)",
    "self.trader.risk_gate.limits.__dict__['max_open_orders'] = 10 ** 9",
    "self.trader.risk_gate.limits.__dict__.update(max_open_orders=10 ** 9)",
    "limits = self.trader.risk_gate.limits\nlimits.max_open_orders = 10 ** 9",
    "limits = self.trader.risk_gate.limits\nlimits.max_open_orders += 10 ** 9",
    "status = self.trader.status()\nstatus.clear()\nreturn status",
    "self.trader.status().clear()",
    "orders = self.trader.book.get_orders()\ndel orders[7]",
    "orders = self.trader.book.get_orders()\norders[7] = None",
    "for position in self.trader.get_positions():\n    position.account = 'DU_OTHER'",
    "positions = self.trader.get_positions()\nfirst = positions[0]\nfirst.contract.conId = 0",
    "book = self.trader.book\nbook.get_orders().pop(7)",
    "setattr(self.trader.risk_gate, 'limits', None)",
    "delattr(self.trader, 'risk_gate')",
    "contracts = self.trader.zmq_pubsub_contracts\ncontracts.update({})",
    "if (limits := self.trader.risk_gate.limits):\n    limits.max_open_orders = 1",
    "self.trader.risk_gate.limits.__setattr__('max_open_orders', 1)",
    "type(self.trader.risk_gate.limits).max_open_orders = 10 ** 9",
    "next(iter(self.trader.get_positions())).account = 'DU_OTHER'",
    "for index, position in enumerate(self.trader.get_positions()):\n    position.account = 'DU_OTHER'",
    "[setattr(position, 'account', 'DU_OTHER') for position in self.trader.get_positions()]",
    "largest = max(self.trader.get_positions(), key=abs)\nlargest.position = 0",
])
def test_the_value_scan_sees_a_write_however_it_is_spelled(body):
    """Guard the guard: each of these is a READ endpoint that is not one."""
    assert _Flow(_parsed_endpoint(body)).mutations() != [], body


@pytest.mark.parametrize('body', [
    "return self.trader.status()",
    "result = {}\nfor value in self.trader.client.ib.accountValues():\n    result[value.tag] = value.value\nreturn result",
    "rows = list(self.trader.get_positions())\nrows.append(None)\nreturn rows",
    "limits = dict(vars(self.trader.risk_gate.limits))\nlimits['max_open_orders'] = 1\nreturn limits",
    "from dataclasses import asdict\nlimits = asdict(self.trader.risk_gate.limits)\nlimits.pop('max_open_orders')\nreturn limits",
    "contract = _routed(self.trader, contract)\ncontract.exchange = 'SMART'\nreturn contract",
    "keys = sorted(self.trader.zmq_pubsub_contracts.keys())\nkeys.reverse()\nreturn keys",
    "total = 0.0\nfor row in self.trader.client.ib.accountValues():\n    total += float(row.value)\nreturn total",
])
def test_the_value_scan_leaves_a_copy_alone(body):
    """The other side of the guard: a value the endpoint BUILT is its own to change."""
    assert _Flow(_parsed_endpoint(body)).mutations() == [], body


# -- 5b. on a witness --------------------------------------------------------------------

class _Witness:
    """A recorder that also remembers what was DONE to it and to whatever its calls return.

    Reads are free. A mutation is anything that would change a real object:
    an attribute or item stored or deleted, a mutating method called, or - seen
    after the run - a name that appeared in the instance's own ``__dict__``,
    which is what ``vars(x)[...] = ...`` and ``object.__setattr__(x, ...)``
    leave behind.
    """

    _OWN = frozenset({'_log', '_path', '_all'})

    def __init__(self, log: List[str], path: str, everyone: List['_Witness']):
        self.__dict__.update(_log=log, _path=path, _all=everyone)
        everyone.append(self)

    def _child(self, path: str) -> '_Witness':
        return type(self)(self._log, path, self._all)

    def __getattr__(self, name: str) -> '_Witness':
        if name.startswith('__') and name.endswith('__'):
            raise AttributeError(name)
        path = f'{self._path}.{name}' if self._path else name
        if name in _MUTATING_METHODS:
            self._log.append(f'{path}(...)')
        return self._child(path)

    def __setattr__(self, name: str, value: Any) -> None:
        self._log.append(f'{self._path}.{name} = ...')

    def __delattr__(self, name: str) -> None:
        self._log.append(f'del {self._path}.{name}')

    def __setitem__(self, key: Any, value: Any) -> None:
        self._log.append(f'{self._path}[{key!r}] = ...')

    def __delitem__(self, key: Any) -> None:
        self._log.append(f'del {self._path}[{key!r}]')

    def __getitem__(self, key: Any) -> '_Witness':
        if isinstance(key, int) and key > 2:
            raise IndexError(key)       # so that iteration by index ends
        return self._child(f'{self._path}[{key!r}]')

    def __call__(self, *args: Any, **kwargs: Any) -> '_Witness':
        return self._child(f'{self._path}()')

    def __await__(self):
        async def itself():
            return self
        return itself().__await__()

    def __iter__(self):
        return iter([self._child(f'{self._path}[*]')])

    def __bool__(self) -> bool:
        return True

    def written_behind_its_back(self) -> List[str]:
        """Names written into an instance directly, or onto the class of this run's witnesses."""
        found = [f'{witness._path or "<service>"}.{name} written directly'
                 for witness in self._all for name in sorted(set(vars(witness)) - self._OWN)]
        return found + [f'type(...).{name} written' for name in sorted(vars(type(self)))
                        if name not in ('__module__', '__doc__', '__firstlineno__', '__static_attributes__')]


def _witness() -> Tuple['_Witness', List[str]]:
    """A service object for one run, of a class of its own: ``type(x).name = ...`` shows, and stays here."""
    log: List[str] = []
    return type('_WitnessOfOneRun', (_Witness,), {})(log, '', []), log


def _run_on(api, name: str) -> None:
    method = getattr(api, name)

    async def run():
        try:
            outcome = method(**_required_arguments(method))
            if inspect.isawaitable(outcome):
                await outcome
        except Exception:
            pass                # a witness is not a Trader; what matters is what was done to it

    asyncio.run(run())


@pytest.mark.parametrize('api_class,name', _NOT_AN_OPERATOR_ACT, ids=_NOT_AN_OPERATOR_ACT_IDS)
def test_only_an_operator_act_mutates_the_service_or_what_it_returns(api_class, name):
    """5b. Executed: nothing was stored into, deleted from or told to change itself."""
    service, log = _witness()
    _run_on(api_class(service), name)
    assert log == [], f'{api_class.__name__}.{name} mutated: {log}'
    assert service.written_behind_its_back() == [], f'{api_class.__name__}.{name}'
    assert len(service._all) > 1, f'{api_class.__name__}.{name} never reached the service object'


def test_the_witness_sees_a_write_however_it_is_spelled():
    """Guard the guard, on the object the endpoints are run on."""
    def done(act) -> List[str]:
        service, log = _witness()
        act(service)
        return log + service.written_behind_its_back()

    def through_vars(trader):
        vars(trader.risk_gate.limits)['max_open_orders'] = 10 ** 9

    def through_the_type(trader):
        object.__setattr__(trader.risk_gate.limits, 'max_open_orders', 10 ** 9)

    def on_what_a_call_returned(trader):
        status = trader.status()
        status.clear()

    def on_an_item_of_it(trader):
        for position in trader.get_positions():
            position.account = 'DU_OTHER'
        del trader.book.get_orders()[7]

    def on_its_class(trader):
        type(trader.risk_gate.limits).max_open_orders = 10 ** 9

    assert done(through_vars) == ['risk_gate.limits.max_open_orders written directly']
    assert done(through_the_type) == ['risk_gate.limits.max_open_orders written directly']
    assert done(on_its_class) == ['type(...).max_open_orders written']
    assert 'max_open_orders' not in vars(_Witness)
    assert done(on_what_a_call_returned) == ['status().clear(...)']
    assert done(on_an_item_of_it) == ['get_positions()[*].account = ...', 'del book.get_orders()[7]']
    assert done(lambda trader: [trader.status(), trader.risk_gate.limits.max_open_orders,
                                list(trader.get_positions()), trader.book.get_orders()[1]]) == []


# -- 5c. on the real stack ---------------------------------------------------------------

_TRADER_NOT_AN_OPERATOR_ACT = sorted(name for name, (kind, _) in TRADER_ENDPOINTS.items() if kind != OPERATOR_ACT)


@pytest.mark.parametrize('name', _TRADER_NOT_AN_OPERATOR_ACT)
def test_no_endpoint_but_an_operator_act_changes_a_live_risk_limit(tmp_path, name):
    """5c. The limits every gate reads are the same object, with the same values, afterwards.

    The harness is the real Trader with a real RiskGate; whatever else the
    endpoint needs and the harness lacks makes it fail, which is not the point:
    whatever it managed to do, it did not touch a limit.
    """
    import dataclasses
    trader = _coordinated_trader(tmp_path, held=100)
    trader.risk_gate = RiskGate(RiskLimits(max_open_orders=7, max_daily_loss=1234.5), trader.event_store)
    gate, limits = trader.risk_gate, trader.risk_gate.limits
    before = dataclasses.asdict(limits)
    try:
        api = TraderServiceApi(trader)
        method = getattr(api, name)

        async def run():
            try:
                outcome = method(**_required_arguments(method))
                if inspect.isawaitable(outcome):
                    await asyncio.wait_for(outcome, timeout=20)
            except Exception:
                pass

        asyncio.run(run())
        assert trader.risk_gate is gate and trader.risk_gate.limits is limits, name
        assert dataclasses.asdict(trader.risk_gate.limits) == before, name
        assert vars(limits) == before, name
    finally:
        _close(trader)


def test_the_one_endpoint_that_changes_a_limit_changes_it_on_that_harness(tmp_path):
    """The control for 5c: the same harness, the same way of calling, the operator act."""
    trader = _coordinated_trader(tmp_path, held=100)
    trader.risk_gate = RiskGate(RiskLimits(max_open_orders=7), trader.event_store)
    try:
        TraderServiceApi(trader).set_risk_limits(max_open_orders=8)
        assert trader.risk_gate.limits.max_open_orders == 8
    finally:
        _close(trader)
