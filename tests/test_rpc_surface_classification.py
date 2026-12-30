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

and the tests hold the source to it five ways:

1. the walked ``@rpcmethod`` set equals the table - an unclassified endpoint
   fails the suite - and the three classes walked are every handler there
   is: nothing else derives from ``RPCHandler``, the marker is applied
   nowhere else, and each RPC server that is built is handed one of the
   three (1b) - and the rest of the code does nothing with a handler class
   but import it, name it as a type and build it on its service (1c);
2. the operations an endpoint performs, read from its source, are exactly its
   row. Every spelling of the service object that can be followed is followed
   - ``self.trader``, an alias of it, ``getattr(self, 'trader')``, the object
   handed to a helper of the module or reached through another method of the
   class - and a use that cannot be followed fails the suite instead of being
   passed over (2b says which spellings are which). Where the scan reads a
   NAME - ``getattr``, the module's helper ``_routed``, the runner
   ``asyncio.to_thread`` - the name is what the scan takes it for: a function
   that binds one of those names itself, by any means, is refused; a helper
   is only ever called and a runner's module only ever read; and what each
   of them is at module level is pinned (2c). A name is followed only
   where it IS a name: the object, or any part of it, bound in the body of a
   class written inside an endpoint is an attribute of that class, reached
   as ``Holder.service``, and is refused where it is bound. A PART of the
   object - its book, its broker client, its executor, a bound method - is
   read as far as the source says what is done to it (read on, called,
   tested, named by a plain assignment) and is refused where it is used as
   a value and so goes on under a name the scan does not follow: a loop
   variable, a parameter, an element of a container. The few parts that
   are plain values are listed (``_PLAIN_VALUES``). What a CALL on the
   service hands back is not a part of it: the call is the operation the
   row names, and what the endpoint then does to the value is section 5's
   to follow - for writes, and for what is called on it. So that ``self``
   is the only way to that object, the rest of each API module is pinned as
   well: no wrapper around the constructor's argument, no decorator around
   an endpoint - on the endpoint or on the class - and nothing put in an
   endpoint's place afterwards: what the class holds under an endpoint's
   name when it has been imported IS the function its source defines; it
   still is, and the object the server is handed holds the service object
   and nothing else, once each service has built its server (the three
   starts are run for that); outside the API modules every reference to a
   handler class or to its module is one of five listed uses, none of which
   can change the class (1c); and no endpoint writes an attribute of the API
   object. No function in the module but the helpers listed, each of them
   read with the endpoints that call it, no name from outside but the ones
   listed (2c). Not seen, and said where it is checked: something put under
   an endpoint's name AFTER a server is built, by code that names neither
   the class nor its module;
3. a class may only use the doors of its class: a READ endpoint touches no
   order, cancel, strategy-control or reconciliation door and writes nothing;
4. run against the real stack, no endpoint outside the two GATED_OPEN ones can
   add a share of exposure, whatever it is sent - and, run on a recorder, no
   endpoint touches anything its row does not name;
5. "writes nothing" holds however the write is spelled: through ``vars()``,
   through ``object.__setattr__``, or on a value a call on the service
   returned (section 5 says what its three checks see and what they do not)
   - and every method an endpoint CALLS on such a value is listed, endpoint
   by endpoint: a method of a thing a call returned is in no row. A value is
   followed from name to name, through an operator, into a container, and
   into a function it is handed to or that is handed to whatever calls it;
   the ways it is NOT followed are listed in section 5 and held to the code
   case by case (``_NOT_FOLLOWED_BY_THE_VALUE_SCAN``).
"""

import ast
import asyncio
import dataclasses
import datetime as dt
import inspect
import math
import pathlib
import re
import symtable
import tempfile

from typing import Any, Dict, FrozenSet, List, Optional, Set, Tuple

import pytest

from hypothesis import event, given, HealthCheck, settings, strategies as st
from ib_async import Order, Stock
from review.test_review_order_contract import _coordinated_trader, _stock
from trader.data.proposal_expiry import proposal_ttl
from trader.messaging.data_service_api import DataServiceApi
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.messaging.trader_service_api import TraderServiceApi
from trader.messaging.trigger_service_api import TriggerServiceApi
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.risk_gate import RiskGate, RiskLimits


REPO = pathlib.Path(__file__).resolve().parent.parent

# ----------------------------------------------------------------------------- the classes

READ = 'read'                  # answers a question; changes no order, position, limit, roster or journal
HOUSEKEEPING = 'housekeeping'  # market-data subscriptions and client-id bookkeeping of the service itself
REDUCE_ONLY = 'reduce-only'    # may cancel working orders or reduce a held position; can never add exposure
GATED_OPEN = 'gated-open'      # may open exposure; every opening share faces the gates
OPERATOR_ACT = 'operator-act'  # changes what the system will do next: limits, roster, reconciliation state
DATA = 'data'                  # history downloads; the data service holds no broker order session
INBOX = 'inbox'                # an agent's own triggers and what they found; the trigger service places no order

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
    'view_contract': HOUSEKEEPING,
    'release_view': HOUSEKEEPING,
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
        'executioner.pop_displaced', '_account_for_displaced', 'routable_contract',
        # read, not handed on: is there a durable journal? Then an order sent without an intent id
        # is given the one the Trader would generate, so that the deadline's answer can name it (D42)
        'duckdb_path',
        # the owner's answer A of 2026-12-16: a local question (is the position picture this
        # endpoint's own look was made on known to be incomplete or behind?) and, only then, a
        # bounded wait before the look is taken again. Neither places, cancels or refuses anything.
        '_position_picture_behind', '_wait_for_the_position_picture',
        # an order given as an amount: in what unit is the instrument quoted (pence)? Asks IB's contract
        # details once, 2 s at most, and refuses nothing (Cluster L, 2026-12-23)
        '_learn_the_price_unit'),
    'place_expressive_order': _row(
        GATED_OPEN, 'require_proposal_approval', 'duckdb_path', '_tier_notional', 'proposal_ttl',
        # an approved amount in a currency the account holds none of: the price of the pair, 4 s at most (2026-12-25)
        '_learn_the_price_of_a_pair', '_priced_by_its_pair',
        'split_for_order', 'place_expressive_order', 'routable_contract',
        '_position_picture_behind', '_wait_for_the_position_picture'),      # answer A, as above
    # -- reductions and cancels
    'place_standalone_order': _row(REDUCE_ONLY, 'place_standalone_order', 'routable_contract'),
    'resize_position': _row(REDUCE_ONLY, 'resize_position', 'routable_contract'),
    'emergency_close_position': _row(
        REDUCE_ONLY, 'get_positions', 'ib_account', 'routable_contract', 'place_expressive_order',
        '_position_picture_behind', '_wait_for_the_position_picture'),      # answer A, as above
    'cancel_order': _row(REDUCE_ONLY, 'cancel_order', 'cancel_not_made', 'ended_by_the_cancel_of'),       # reads, the last two: the reason, and what IB ends with it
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
    'view_contract': _row(HOUSEKEEPING, 'view_contract'),
    'release_view': _row(HOUSEKEEPING, 'release_view'),
    'get_unique_client_id': _row(HOUSEKEEPING, 'get_unique_client_id'),
    'release_client_id': _row(HOUSEKEEPING, 'release_client_id'),
    # -- reads
    'get_positions': _row(READ, 'get_positions'),
    'get_position_records': _row(READ, 'get_positions', 'pairs_held'),
    'get_pairs_held': _row(READ, 'pairs_held'),
    'get_pending_proposal_count': _row(READ, 'duckdb_path'),
    'get_pending_proposal_value': _row(READ, 'duckdb_path'),
    'get_working_trades': _row(READ, 'book.working_orders', 'ib_account', 'ended_elsewhere'),
    'get_portfolio': _row(READ, 'client.ib.portfolio'),
    'get_portfolio_summary': _row(READ, 'get_portfolio_summary'),
    'get_universes': _row(READ, 'universe_accessor.list_universes_count'),
    'get_trades': _row(READ, 'book.get_trades'),
    'get_trade_log': _row(READ, 'book.get_trade_log'),
    'get_orders': _row(READ, 'book.get_orders'),
    'get_order_fees': _row(READ, 'fees_of_orders'),                               # what IBKR charged, from the fills and a file of its own
    'get_pnl': _row(READ, 'get_pnl'),
    'get_snapshot': _row(READ, 'client.get_snapshot', 'routable_contract'),
    # the quote and the server's verdict on it for an opening (owner decision 7): asked by approve before it
    # sizes an amount, and by to-market before it cancels an order whose replacement would open
    'get_opening_quote': _row(READ, 'opening_quote', 'routable_contract'),
    'get_price_steps': _row(READ, 'price_steps', 'routable_contract'),            # which prices the instrument has: asked by propose for an opening that states prices, and after a refusal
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
    'get_status': _row(READ, 'status', 'book.get_open_order_count', 'ib_account', 'ended_elsewhere'),
    'ping_ib': _row(READ, 'ping_ib'),
    'scanner_data': _row(READ, 'scanner_data'),
    'scanner_locations': _row(READ, 'scanner_locations'),
    'diagnose_portfolio_feed': _row(READ, 'diagnose_portfolio_feed'),
    'get_history_bars': _row(READ, 'get_history_bars'),
    'get_recent': _row(READ, 'get_recent', 'routable_contract'),
    'get_glance': _row(READ, 'get_glance', 'routable_contract'),
    'get_news_headlines': _row(READ, 'get_news_headlines'),
    'execution_snapshot': _row(READ, 'execution_snapshot'),
    'check_order_margin': _row(READ, 'check_order_margin', 'routable_contract'),   # a what-if; never transmits
    'get_risk_limits': _row(READ, 'risk_gate.limits'),
    'get_ib_account': _row(READ, 'ib_account'),
    'get_trading_identity': _row(READ, 'trading_identity'),                       # four attribute reads (D23)
    'debug_raw_account_values': _row(READ, 'client.ib.accountValues'),
    'reconcile_with_broker': _row(READ, 'reconcile_with_broker'),                 # report-only
    'get_fx_rates': _row(READ, 'fx_rates_to_base'),
    # what an OPENING in a currency the account states no rate for is valued at: IB's last price of the pair (2026-12-25)
    'get_opening_rate': _row(READ, 'rate_for_an_opening'),
    'get_account_values': _row(READ, 'client.ib.accountValues', 'client.ib.managedAccounts', 'ib_account'),
    'get_account_cash_by_currency': _row(
        READ, 'client.ib.accountValues', 'client.ib.managedAccounts', 'ib_account',
        'fx_rates_to_base'),                                                      # the rates the trader believes (BUG-401)
}

STRATEGY_ENDPOINTS: Dict[str, Row] = {
    # `_reconcile`: an enable that REPLACED the deployment (owner decision 49) runs the pass that
    # subscribes the replacement, in the same act, as the reload below does.
    'enable_strategy': _row(OPERATOR_ACT, 'get_strategy', 'enable_strategy', '_reconcile', 'get_strategies'),
    'disable_strategy': _row(OPERATOR_ACT, 'get_strategy', 'disable_strategy', 'get_strategies'),
    'reload_strategies': _row(OPERATOR_ACT, 'config_loader', 'strategy_config_file', '_reconcile', 'get_strategies',
                              'not_loaded_warnings'),          # read: why a configured strategy is not running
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

# Whoever reaches the port may register and remove triggers and take calls. That is all it may cause: the
# service reads (prices as a viewer, the event log, the portfolio), and its answer is what an LLM acts on
# through `mmr`, where the role, the risk gate and the approvals are.
TRIGGER_ENDPOINTS: Dict[str, Row] = {name: _row(INBOX, name) for name in (
    'register', 'unregister', 'wait', 'begin', 'finish', 'hold', 'leave', 'reads', 'listed', 'calls', 'limit')}

# api class -> (its table, the attribute holding the service object, that object's doors)
SURFACE = {
    TraderServiceApi: (TRADER_ENDPOINTS, 'trader', TRADER_DOORS),
    StrategyServiceApi: (STRATEGY_ENDPOINTS, 'strategy', STRATEGY_DOORS),
    DataServiceApi: (DATA_ENDPOINTS, 'service', {}),
    TriggerServiceApi: (TRIGGER_ENDPOINTS, 'service', {}),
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
        'DataServiceApi': 4, 'StrategyServiceApi': 10, 'TraderServiceApi': 70, 'TriggerServiceApi': 11}


def test_exactly_two_endpoints_may_open_exposure():
    opening = sorted(f'{api.__name__}.{name}' for api, name in ROWS if SURFACE[api][0][name][0] == GATED_OPEN)
    assert opening == ['TraderServiceApi.place_expressive_order', 'TraderServiceApi.place_order_simple']


# -- 1b. the three classes are every handler there is ---------------------------------------
# The walk enumerates the endpoints of three classes. That is the surface only if nothing else
# answers an RPC. An RPC server dispatches on whatever object it is handed, and asks one thing of
# a method: that it carries the marker. So an endpoint can be added on none of the three classes -
# a subclass of one with a method more, a fourth handler class, an object whose method was marked
# by hand - and handed to a server, and every test above still reads the three classes it knows.
# Pinned here, over every production source file: which classes are handlers, where the marker
# is applied or even named, and what each RPC server that is built is given to serve.

_PRODUCTION_ROOTS = ('trader', 'web', 'pycron', 'scripts', 'strategies', 'skills', 'research')
_RPC_PLUMBING = 'trader/messaging/clientserver.py'
# the classified classes, by the module each is written in
_HANDLER_CLASSES = {
    'trader/messaging/data_service_api.py': 'DataServiceApi',
    'trader/messaging/strategy_service_api.py': 'StrategyServiceApi',
    'trader/messaging/trader_service_api.py': 'TraderServiceApi',
    'trader/messaging/trigger_service_api.py': 'TriggerServiceApi',
}
# every place an RPC server is built -> (what it is handed to serve, as written; where that name comes from)
_SERVERS: Dict[str, Tuple[str, str]] = {
    'trader/trading/trading_runtime.py': ('bus.TraderServiceApi(self)', 'trader.messaging.trader_service_api'),
    'trader/strategy/strategy_runtime.py': ('bus.StrategyServiceApi(self)', 'trader.messaging.strategy_service_api'),
    'trader/data_service.py': ('DataServiceApi(self)', 'trader.messaging.data_service_api.DataServiceApi'),
    'trader/triggers/service.py': ('TriggerServiceApi(self)', 'trader.messaging.trigger_service_api.TriggerServiceApi'),
}


def _production_trees() -> Dict[str, ast.Module]:
    files = sorted(REPO.glob('*.py'))
    for root in _PRODUCTION_ROOTS:
        files.extend(sorted((REPO / root).rglob('*.py')))
    return {str(path.relative_to(REPO)): ast.parse(path.read_text(), filename=str(path)) for path in files}


_PRODUCTION = _production_trees()


def _last_name(node: ast.AST) -> str:
    """``bus.TraderServiceApi`` / ``RPCServer[bus.TraderServiceApi]`` -> the name it ends in."""
    if isinstance(node, ast.Subscript):
        node = node.value
    return ast.unparse(node).split('.')[-1]


def _imported_as(tree: ast.Module, name: str) -> List[str]:
    """What module-level imports bind ``name`` to, in a file."""
    bound = []
    for statement in tree.body:
        if isinstance(statement, ast.ImportFrom):
            bound += [f'{statement.module}.{alias.name}' for alias in statement.names
                      if (alias.asname or alias.name) == name]
        elif isinstance(statement, ast.Import):
            bound += [alias.name for alias in statement.names if alias.asname == name]
    return bound


def test_the_classified_classes_are_the_only_rpc_handlers_there_are():
    """A class that derives from ``RPCHandler`` - or from a class that does - is one of the three."""
    handlers: Set[Tuple[str, str]] = set()
    known = {'RPCHandler'}
    grew = True
    while grew:                                     # to a fixed point: a subclass of a subclass
        grew = False
        for relative, tree in _PRODUCTION.items():
            for node in ast.walk(tree):
                if (isinstance(node, ast.ClassDef) and (relative, node.name) not in handlers
                        and any(_last_name(base) in known for base in node.bases)):
                    handlers.add((relative, node.name))
                    known.add(node.name)
                    grew = True
    assert handlers == set(_HANDLER_CLASSES.items()), (
        f'RPC handler classes in the source: {sorted(handlers)}. A handler that is not one of the three '
        f'classified classes has endpoints this file never walked.')
    # ... and in the running interpreter: no class of the PRODUCT derives from them but these.
    # (Test files define handlers of their own; those are not the product's. The base is taken
    # from the classes themselves and the comparison is by name, so that this does not depend on
    # which module objects another test of the session has left in sys.modules.)
    def of_the_product(classes) -> set:
        return {f'{cls.__module__}.{cls.__qualname__}' for cls in classes if cls.__module__.split('.')[0] == 'trader'}

    bases = {api.__mro__[1] for api in APIS}
    assert {f'{base.__module__}.{base.__qualname__}' for base in bases} == {'trader.messaging.clientserver.RPCHandler'}
    derived = set().union(*(of_the_product(base.__subclasses__()) for base in bases))
    assert derived == {f'{api.__module__}.{api.__qualname__}' for api in APIS}
    assert all(of_the_product(api.__subclasses__()) == set() for api in APIS)


def test_an_endpoint_is_marked_in_an_api_module_and_nowhere_else():
    """The marker is applied in the three API modules, and its attribute is written once: by the
    marker itself. ``method._is_rpc_method = True`` anywhere else makes an endpoint of a method
    of any object, with no decorator to find."""
    decorated, named = set(), {}
    for relative, tree in _PRODUCTION.items():
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and any(
                    _last_name(decorator) == 'rpcmethod' for decorator in node.decorator_list):
                decorated.add(relative)
            spelled = ((isinstance(node, ast.Attribute) and node.attr == '_is_rpc_method')
                       or (isinstance(node, ast.Constant) and node.value == '_is_rpc_method'))
            if spelled:
                named[relative] = named.get(relative, 0) + 1
    assert decorated == set(_HANDLER_CLASSES)
    # in the plumbing: the marker sets it, the dispatcher reads it
    assert named == {_RPC_PLUMBING: 2}, named


def test_every_rpc_server_serves_a_classified_class_built_on_its_own_service():
    """Three servers are built, each handed ``<its classified class>(self)`` - not a subclass of
    it, not another handler, not an object from somewhere else."""
    built: Dict[str, List[str]] = {}
    for relative, tree in _PRODUCTION.items():
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and _last_name(node.func) == 'RPCServer':
                served = [keyword.value for keyword in node.keywords if keyword.arg == 'instance'] or node.args[:1]
                built.setdefault(relative, []).append(ast.unparse(served[0]) if served else '<nothing>')
    # the data service names its handler before it hands it over: read through that one name
    data_service = _PRODUCTION['trader/data_service.py']
    assert built.pop('trader/data_service.py') == ['api']
    bound_to_api = [ast.unparse(node.value) for node in ast.walk(data_service)
                    if isinstance(node, (ast.Assign, ast.AnnAssign, ast.NamedExpr))
                    and any(isinstance(target, ast.Name) and target.id == 'api'
                            for target in (node.targets if isinstance(node, ast.Assign) else [node.target]))]
    built['trader/data_service.py'] = bound_to_api
    assert built == {relative: [served] for relative, (served, _) in _SERVERS.items()}, built
    for relative, (served, origin) in _SERVERS.items():
        name = served.split('(')[0].split('.')[0]               # `bus`, or the class itself
        assert _imported_as(_PRODUCTION[relative], name) == [origin], (relative, name)


@pytest.mark.parametrize('source,what', [
    ("class Everything(TraderServiceApi):\n    pass\n", 'a subclass of a classified class'),
    ("class Everything(bus.TraderServiceApi):\n    pass\n", 'the same, through the module'),
    ("class Admin(RPCHandler):\n    pass\n", 'a fourth handler'),
    ("class Admin(clientserver.RPCHandler):\n    pass\n", 'the same, through the module'),
    ("class Typed(RPCHandler[int]):\n    pass\n", 'a subscripted base'),
])
def test_a_handler_class_is_seen_however_its_base_is_spelled(source, what):
    """Guard the guard for the scan of handler classes."""
    known = {'RPCHandler', 'TraderServiceApi'}
    node, = ast.parse(source).body
    assert any(_last_name(base) in known for base in node.bases), what                  # type: ignore[attr-defined]


# -- 1c. what the rest of the code does with a handler class ---------------------------------
# 1b pins which classes are handlers and what each server is handed. Section 2c pins what a handler
# class holds once it has been imported. Between the two there was room: the module that BUILDS a
# server names the class, and can put another function under an endpoint's name before it hands
# the class over. Written just before the server is built in trading_runtime.py -
#
#     _status = bus.TraderServiceApi.get_status
#     def _timed_status(api): ...                       # may call api.trader.cancel_all()
#     vars(_timed_status).update(vars(_status))         # the marker travels, and is never spelled
#     bus.TraderServiceApi.get_status = _timed_status
#
# - that passed every test of this file: 1b read what `instance=` is handed, 2c had asked the class
# when the test session imported it, and nothing ran the line.
#
# So every reference to a handler class or to the module it is written in, in every production
# source file but the three API modules themselves, is listed here with what it is used for. There
# are five uses, and none of them can change the class:
#
#     imports ...                     an import binds the class, or its module under a name
#     named as a type                 the argument of RPCClient[...] / RPCServer[...], in an annotation
#     a client built / a server built RPCClient[...](...) / RPCServer[...](...)
#     the handler a server is built with      <the class>(self), handed to an RPCServer as `instance=` -
#                                     where it is built, or through one name bound once and read once
#
# Anything else - an attribute taken from the class, the class or its module handed to a function,
# a second name for either, either of them named by a string - is an OTHER use: it is in no table,
# and fails here until somebody has looked at it. What this cannot see is said in 2c, where the
# class is asked again once each service has built its server. (Two ways to a handler class
# WITHOUT its name do show in a source file - the class every handler derives from, and the marker
# - and are pinned after the table: neither is named outside the plumbing and the API modules.)

_API_MODULES = {relative[:-len('.py')].replace('/', '.'): name for relative, name in _HANDLER_CLASSES.items()}
_HANDLER_USES: Dict[str, Dict[str, List[str]]] = {
    'trader/sdk.py': {
        '<module>': ['imports DataServiceApi', 'imports TraderServiceApi'],
        'MMR.__init__': ['named as a type: RPCClient[DataServiceApi]', 'named as a type: RPCClient[TraderServiceApi]'],
        # SDK client construction uses RPCClient without runtime type arguments.
        # Both service types are imported only for annotations.
        'MMR._data_rpc': ['named as a type: RPCClient[DataServiceApi]'],
        'MMR._rpc': ['named as a type: RPCClient[TraderServiceApi]'],
    },
    'trader/data_service.py': {
        '<module>': ['imports DataServiceApi'],
        'DataService.start_server': ["the handler a server is built with: DataServiceApi(self), through the name 'api'"],
    },
    'trader/triggers/service.py': {
        '<module>': ['imports TriggerServiceApi'],
        'TriggerService.run': ['the handler a server is built with: TriggerServiceApi(self)'],
    },
    'trader/trading/trading_runtime.py': {
        '<module>': ['imports the module of StrategyServiceApi as strategy_bus',
                     'imports the module of TraderServiceApi as bus'],
        'Trader.__init__': ['named as a type: RPCClient[StrategyServiceApi]',
                            'named as a type: RPCServer[TraderServiceApi]'],
        'Trader.connect': ['a client built: RPCClient[StrategyServiceApi]', 'a server built: RPCServer[TraderServiceApi]',
                           'the handler a server is built with: TraderServiceApi(self)'],
    },
    'trader/strategy/strategy_runtime.py': {
        '<module>': ['imports the module of StrategyServiceApi as bus'],
        'StrategyRuntime.__init__': ['named as a type: RPCServer[StrategyServiceApi]'],
        'StrategyRuntime.connect': ['a client built: RPCClient[TraderServiceApi]',
                                    'a server built: RPCServer[StrategyServiceApi]', 'imports TraderServiceApi',
                                    'the handler a server is built with: StrategyServiceApi(self)'],
    },
}


def _scope_of_each(tree: ast.AST) -> Dict[ast.AST, str]:
    """Every node -> the qualified name of the def / class it is written in."""
    scopes: Dict[ast.AST, str] = {}

    def walk(node: ast.AST, stack: Tuple[str, ...]) -> None:
        for child in ast.iter_child_nodes(node):
            scopes[child] = '.'.join(stack) or '<module>'
            inside = stack + (child.name,) if isinstance(
                child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) else stack
            walk(child, inside)

    walk(tree, ())
    return scopes


def _docstrings(tree: ast.AST) -> Set[int]:
    """The string that opens a module, a class or a function: prose about the code, never a value in it."""
    return {id(node.body[0].value) for node in ast.walk(tree)
            if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
            and node.body and isinstance(node.body[0], ast.Expr)
            and isinstance(node.body[0].value, ast.Constant) and isinstance(node.body[0].value.value, str)}


def _use_of_a_handler_class(reference: ast.AST, parent: Dict[ast.AST, ast.AST]) -> str:
    """What is done with ``reference``, a Name or an Attribute that names a handler class."""
    name = _last_name(reference)
    above = parent.get(reference)
    if isinstance(above, ast.Subscript) and above.slice is reference and _last_name(above.value) in ('RPCClient', 'RPCServer'):
        typed, kind = above, _last_name(above.value)
        use = parent.get(typed)
        if isinstance(use, ast.Call) and use.func is typed:
            return f'a {"client" if kind == "RPCClient" else "server"} built: {kind}[{name}]'
        inner = typed
        while isinstance(use, ast.Subscript) and use.slice is inner:        # Optional[RPCClient[...]]
            inner, use = use, parent.get(use)
        annotated = ((isinstance(use, (ast.AnnAssign, ast.arg)) and use.annotation is inner)
                     or (isinstance(use, (ast.FunctionDef, ast.AsyncFunctionDef)) and use.returns is inner))
        if annotated:
            return f'named as a type: {kind}[{name}]'
    elif (isinstance(above, ast.Call) and above.func is reference and not above.keywords
          and [ast.unparse(argument) for argument in above.args] == ['self']):
        built, use = above, parent.get(above)
        if _is_the_instance_of_a_server(use, built, parent):
            return f'the handler a server is built with: {name}(self)'
        if (isinstance(use, ast.Assign) and use.value is built and len(use.targets) == 1
                and isinstance(use.targets[0], ast.Name)):
            # named before it is handed over: bound once, read once, and that once as `instance=`
            local, function = use.targets[0].id, use
            while not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Module)):
                function = parent[function]
            named = [node for node in ast.walk(function) if isinstance(node, ast.Name) and node.id == local]
            read = [node for node in named if isinstance(node.ctx, ast.Load)]
            if len(named) == 2 and len(read) == 1 and _is_the_instance_of_a_server(parent.get(read[0]), read[0], parent):
                return f'the handler a server is built with: {name}(self), through the name {local!r}'
    return f'OTHER: `{ast.unparse(above)[:100] if above is not None else ast.unparse(reference)}`'


def _is_the_instance_of_a_server(keyword: Optional[ast.AST], value: ast.AST, parent: Dict[ast.AST, ast.AST]) -> bool:
    """``value`` is what an ``RPCServer(...)`` call is given as ``instance=``."""
    call = parent.get(keyword) if keyword is not None else None
    return (isinstance(keyword, ast.keyword) and keyword.arg == 'instance' and keyword.value is value
            and isinstance(call, ast.Call) and _last_name(call.func) == 'RPCServer')


def _handler_uses_in(tree: ast.Module) -> Dict[str, List[str]]:
    """scope -> every use, in one source file, of a handler class or of the module it is written in."""
    parent = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    scopes, docstrings = _scope_of_each(tree), _docstrings(tree)
    classes, uses = set(_API_MODULES.values()), []
    modules: Dict[str, str] = {}                 # a local name for an API module -> the handler class written in it
    for node in ast.walk(tree):                  # 1. what the imports bind
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if node.module in _API_MODULES and alias.name == _API_MODULES[node.module] and alias.asname is None:
                    uses.append((node, f'imports {alias.name}'))
                elif node.module in _API_MODULES:        # the class under another name, a helper, the marker, `*`
                    uses.append((node, f'OTHER: `{ast.unparse(node)}`'))
                elif f'{node.module}.{alias.name}' in _API_MODULES:
                    modules[alias.asname or alias.name] = _API_MODULES[f'{node.module}.{alias.name}']
                    uses.append((node, f'imports the module of {modules[alias.asname or alias.name]} '
                                       f'as {alias.asname or alias.name}'))
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name in _API_MODULES and alias.asname:
                    modules[alias.asname] = _API_MODULES[alias.name]
                    uses.append((node, f'imports the module of {modules[alias.asname]} as {alias.asname}'))
                elif alias.name in _API_MODULES:         # under its dotted name: reached as `trader.messaging...`
                    uses.append((node, f'OTHER: `{ast.unparse(node)}`'))
    for node in ast.walk(tree):                  # 2. every reference
        if isinstance(node, ast.Name) and node.id in classes or isinstance(node, ast.Attribute) and node.attr in classes:
            uses.append((node, _use_of_a_handler_class(node, parent)))
        elif isinstance(node, ast.Name) and node.id in modules:
            above = parent.get(node)
            if not (isinstance(above, ast.Attribute) and above.value is node and above.attr == modules[node.id]
                    and isinstance(node.ctx, ast.Load)):
                uses.append((node, f'OTHER: the module, as `{ast.unparse(above)[:100] if above is not None else node.id}`'))
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings:
            named = [name for name in sorted(classes | {module.split('.')[-1] for module in _API_MODULES})
                     if re.search(rf'(?<![A-Za-z0-9_]){re.escape(name)}(?![A-Za-z0-9_])', node.value)]
            if named:
                uses.append((node, f'OTHER: {named} named by the string {node.value[:60]!r}'))
    found: Dict[str, List[str]] = {}
    for node, use in uses:
        found.setdefault(scopes.get(node, '<module>'), []).append(use)
    return {scope: sorted(found[scope]) for scope in found}


def test_every_use_of_a_handler_class_outside_its_own_module_is_a_listed_one():
    """Walked over every production source file. A reference that is not in the table - a new one,
    or one of the listed ones used for something else - fails until it has been looked at."""
    found = {relative: uses for relative, tree in _PRODUCTION.items() if relative not in _HANDLER_CLASSES
             for uses in [_handler_uses_in(tree)] if uses}
    other = {(relative, scope): [use for use in uses if use.startswith('OTHER')]
             for relative, scopes in found.items() for scope, uses in scopes.items()}
    assert {where: uses for where, uses in other.items() if uses} == {}, (
        'a handler class, or the module it is written in, is used for something that is neither an import, a '
        'type, the construction of a client or a server, nor the handler a server is built with. What is done '
        'with the class there can put another function under an endpoint\'s name before the server is built.')
    assert found == _HANDLER_USES, (
        f'the uses of the handler classes outside their own modules changed: '
        f'{ {key: found.get(key) for key in sorted(set(found) | set(_HANDLER_USES)) if found.get(key) != _HANDLER_USES.get(key)} }')
    # the table itself lists no OTHER use; there are 21 uses today
    listed = [use for scopes in _HANDLER_USES.values() for uses in scopes.values() for use in uses]
    assert not any(use.startswith('OTHER') for use in listed) and len(listed) == 23


def test_the_base_class_and_the_marker_are_named_only_where_handlers_are_written():
    """The table above sees a handler class where it is NAMED. There are two ways to one without
    its name that show in a source file: the class every handler derives from
    (``RPCHandler.__subclasses__()``), and the marker, which makes an endpoint of whatever it is
    called on. Neither name stands in a production source file outside the RPC plumbing and the
    three API modules - not as a name, an attribute, an import or a string - and nothing in
    production asks a class for its subclasses."""
    watched = ('RPCHandler', 'rpcmethod', '__subclasses__')
    named: Dict[str, Set[str]] = {}
    for relative, tree in _PRODUCTION.items():
        docstrings = _docstrings(tree)
        for node in ast.walk(tree):
            if isinstance(node, ast.Name):
                spelled = [node.id]
            elif isinstance(node, ast.Attribute):
                spelled = [node.attr]
            elif isinstance(node, ast.alias):
                spelled = [node.name.split('.')[-1], (node.asname or node.name).split('.')[-1]]
            elif isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings:
                spelled = re.findall(r'[A-Za-z_][A-Za-z0-9_]*', node.value)
            else:
                continue
            named.setdefault(relative, set()).update(name for name in spelled if name in watched)
    named = {relative: names for relative, names in named.items() if names}
    assert set(named) == {_RPC_PLUMBING, *_HANDLER_CLASSES}, sorted(named)
    assert all(names == {'RPCHandler', 'rpcmethod'} for relative, names in named.items() if relative in _HANDLER_CLASSES)
    assert not any('__subclasses__' in names for names in named.values()), named


_AS_THE_SERVICES_USE_ONE = (
    "import trader.messaging.trader_service_api as bus\n"
    "from trader.messaging.data_service_api import DataServiceApi\n"
    "class Service:\n"
    "    def __init__(self):\n"
    "        self.server: RPCServer[bus.TraderServiceApi]\n"
    "        self.client: Optional[RPCClient[DataServiceApi]] = None\n"
    "    def client_of(self) -> RPCClient[DataServiceApi]:\n"
    "        return RPCClient[DataServiceApi](address)\n"
    "    def connect(self):\n"
    "        self.server = RPCServer[bus.TraderServiceApi](instance=bus.TraderServiceApi(self), port=1)\n"
    "    def start(self):\n"
    "        api = DataServiceApi(self)\n"
    "        return RPCServer(instance=api, port=2)\n")
_USED_FOR_SOMETHING_ELSE = {
    # the counterexample of record, line by line
    'an attribute taken from the class': "        _status = bus.TraderServiceApi.get_status\n",
    'an attribute of the class written': "        bus.TraderServiceApi.get_status = _timed_status\n",
    'the class handed to a function': "        instrument(bus.TraderServiceApi)\n",
    'the class handed to setattr': "        setattr(bus.TraderServiceApi, 'get_status', _timed_status)\n",
    'the class given a second name': "        Api = bus.TraderServiceApi\n",
    'the class read through vars()': "        vars(DataServiceApi)['status'] = _timed_status\n",
    'the class in a tuple': "        for api in (DataServiceApi,):\n            api.status = _timed_status\n",
    'the class as a default': "        def later(api=DataServiceApi):\n            api.status = _timed_status\n",
    'the class subscripted by something else': "        Wrapped[DataServiceApi].status = _timed_status\n",
    'the class as the argument of another generic, built': "        return Wrapped[DataServiceApi](self)\n",
    'the class as the argument of another generic, in an annotation': "        wrapped: Wrapped[DataServiceApi] = None\n",
    'the class called with something else': "        api = DataServiceApi(wrapped(self))\n",
    'a handler built on something else, and served': "        return RPCServer(instance=DataServiceApi(wrapped(self)), port=2)\n",
    'a handler built with an argument more, and served': "        return RPCServer(instance=DataServiceApi(self, wrap=True), port=2)\n",
    'a handler handed to a server, but not as what it serves':
        "        return RPCServer(instance=other, fallback=DataServiceApi(self), port=2)\n",
    'the module given a second name': "        module = bus\n",
    'the module handed to a function': "        setattr(bus, 'getattr', _timed_getattr)\n",
    'another attribute of the module': "        bus._routed = _timed_routed\n",
    'an attribute of the module written': "        bus.TraderServiceApi = Wrapped\n",
    'the class named by a string': "        getattr(bus, 'TraderServiceApi').get_status = _timed_status\n",
    'the module named by a string': "        sys.modules['trader.messaging.trader_service_api'].getattr = _timed_getattr\n",
    'a helper imported from the API module': "        from trader.messaging.trader_service_api import _routed\n",
    'the class imported under another name': "        from trader.messaging.trader_service_api import TraderServiceApi as Api\n",
    'everything imported from the API module': "        from trader.messaging.trader_service_api import *\n",
    'the module imported under its dotted name': "        import trader.messaging.trader_service_api\n",
    'the handler built, named, and written to': "        api = DataServiceApi(self)\n        api.status = _timed_status\n"
                                                "        return RPCServer(instance=api, port=2)\n",
    'the handler built and handed to something else': "        return Wrapped(instance=DataServiceApi(self))\n",
    'the handler built and kept': "        self.api = DataServiceApi(self)\n",
}


def test_the_scan_of_handler_uses_reads_the_five_uses_and_nothing_else_as_one():
    """Guard the guard: the five uses, as the services write them - and everything else is OTHER."""
    assert _handler_uses_in(ast.parse(_AS_THE_SERVICES_USE_ONE)) == {
        '<module>': ['imports DataServiceApi', 'imports the module of TraderServiceApi as bus'],
        'Service.__init__': ['named as a type: RPCClient[DataServiceApi]', 'named as a type: RPCServer[TraderServiceApi]'],
        'Service.client_of': ['a client built: RPCClient[DataServiceApi]', 'named as a type: RPCClient[DataServiceApi]'],
        'Service.connect': ['a server built: RPCServer[TraderServiceApi]',
                            'the handler a server is built with: TraderServiceApi(self)'],
        'Service.start': ["the handler a server is built with: DataServiceApi(self), through the name 'api'"],
    }
    for what, lines in _USED_FOR_SOMETHING_ELSE.items():
        source = _AS_THE_SERVICES_USE_ONE + "    def somewhere(self):\n" + lines
        uses = [use for scope, found in _handler_uses_in(ast.parse(source)).items()
                if scope.startswith('Service.somewhere') for use in found]
        assert any(use.startswith('OTHER') for use in uses), (what, uses)


# ----------------------------------------------------------------------------- 2. the source

def _named_getattr(node: Optional[ast.AST]) -> Optional[Tuple[str, ast.AST, str]]:
    """``getattr(x, 'name'[, default])`` / ``hasattr(x, 'name')`` -> (which, x, 'name')."""
    if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
            and node.func.id in ('getattr', 'hasattr') and 2 <= len(node.args) <= 3 and not node.keywords
            and isinstance(node.args[1], ast.Constant) and isinstance(node.args[1].value, str)):
        return node.func.id, node.args[0], node.args[1].value
    return None


# Runners: ``runner(f, ...)`` calls ``f``, and its value is what ``f`` hands back.
_CALLS_ITS_FIRST_ARGUMENT = frozenset({'asyncio.to_thread'})

# -- what the two scans know BY NAME ----------------------------------------------------------
# The source scan (this section) and the value scan (section 5) each give a meaning to a handful
# of names without looking at what the name is bound to: ``getattr(x, 'name')`` is an attribute
# read, ``asyncio.to_thread(f)`` calls ``f``, ``_routed(self.trader, contract)`` is the module's
# helper of that name, ``list(positions)`` is a new list of the same elements. The lists are here,
# before both scans, because the first thing the source scan does with them is to REFUSE an
# endpoint in which one of these names is bound to something else (``_Endpoint._refuse_a_name_
# read_by_name_that_is_bound_here``): the meaning a name is given holds only where the name is
# the builtin, the standard library's module or the module's own function.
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
                                      'zip', 'filter', 'max', 'min', 'anext', 'aiter'})
# Plain functions that build a NEW container out of the elements of their argument: the container
# is the endpoint's own to change, what is in it is not. (``sum(lists, [])`` is one: a list of what
# the lists held.)
_COPIES_THE_ELEMENTS_OF_ITS_ARGUMENT = frozenset({'list', 'tuple', 'set', 'frozenset', 'sorted', 'dict', 'sum'})
_COPIES_ITSELF = frozenset({'copy'})                         # ``rows.copy()``: another container of the same
# Plain functions that call their first argument on each element of what follows: what they yield
# is what that function hands back. (``filter`` calls its first argument too, and hands back the
# elements themselves: it is in the list above.)
_CALLS_ITS_FIRST_ARGUMENT_ON_EACH = frozenset({'map'})
# Methods of a container that hand back what is in it ...
_HANDS_BACK_AN_ELEMENT = frozenset({'pop', 'popitem', 'popleft', 'get', 'setdefault', 'values', 'items',
                                    '__getitem__', '__next__'})
# ... and those of them that hand back the DEFAULT they were given when there is no such element.
_HANDS_BACK_ITS_DEFAULT = frozenset({'pop', 'get', 'setdefault'})
# Methods that put something into a container UNDER an index or a key, which they are given first.
_TAKES_A_KEY_FIRST = frozenset({'insert', 'setdefault', '__setitem__'})

# The builtins either scan reads by name ...
_BUILTINS_READ_BY_NAME = (frozenset({'getattr', 'hasattr', 'setattr', 'delattr'}) | _HANDS_BACK_ITS_ARGUMENT
                          | _COPIES_THE_ELEMENTS_OF_ITS_ARGUMENT | _CALLS_ITS_FIRST_ARGUMENT_ON_EACH)
# ... and the modules a runner is an attribute of. (The third kind of name is the module's own
# helpers, which differ from one API module to the next: ``_Endpoint.helpers``.)
_RUNNER_MODULES = frozenset(runner.split('.')[0] for runner in _CALLS_ITS_FIRST_ARGUMENT)


def _is_dunder(name: str) -> bool:
    """``__add__``, ``__iter__``: an operator or a protocol, called by its own name."""
    return len(name) > 4 and name.startswith('__') and name.endswith('__')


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


def _bound_inside(function: ast.AST) -> Set[str]:
    """Every name that is BOUND anywhere inside ``function`` - its own parameters, and whatever its
    body, a function, a lambda, a comprehension or a class written in it binds.

    Asked of Python's own symbol table, not of a list of the ways a name can be bound: an
    assignment (plain, annotated, augmented, by unpacking), a ``def`` or a ``class``, a loop, a
    ``with``, an ``except``, an import, a parameter, a walrus, a ``match``, a ``del``, a type
    parameter - and a ``global`` declaration, which makes the name the module's from there on.
    (A ``nonlocal`` one needs the name bound in a function around it, where it is found.)
    """
    top = symtable.symtable(ast.unparse(function), '<endpoint>', 'exec')
    bound: Set[str] = set()
    tables = list(top.get_children())
    while tables:
        table = tables.pop()
        tables.extend(table.get_children())
        for symbol in table.get_symbols():
            if (symbol.is_assigned() or symbol.is_parameter() or symbol.is_imported()
                    or symbol.is_declared_global()):
                bound.add(symbol.get_name())
    return bound

# The parts of each service object that are PLAIN VALUES - text, a duration, a record of numbers -
# and that an endpoint uses as one: compared, put in a reply, handed to a function. Every other
# part (the book, the broker client, the executor, a bound method) may be read on, called, tested
# or given a name by a plain assignment, and nothing else: used as a value it leaves the scan
# (_Endpoint._part_stays_in_sight). An entry here says "what is done with this value needs no
# reading", so each one was looked at; `test_the_parts_listed_as_plain_values_are_plain_values`
# holds the list to what the endpoints use and to what those attributes hold.
_PLAIN_VALUES: Dict[type, FrozenSet[str]] = {
    TraderServiceApi: frozenset({
        'ib_account',           # the account id, a string: compared with and put into replies
        'duckdb_path',          # a path, a string: handed to ProposalStore
        'proposal_ttl',         # a timedelta or None: handed to is_expired / describe_ttl
        'risk_gate.limits',     # the RiskLimits record: handed to asdict (and, by the one operator act, to setattr)
    }),
    StrategyServiceApi: frozenset({
        'strategy_config_file',     # a path, a string: handed to the config loader
    }),
    DataServiceApi: frozenset(),
    TriggerServiceApi: frozenset(),
}


class _Endpoint:
    """What one endpoint does to the service object, read from its source.

    The service object is reached through ``self.<root>`` and through nothing
    else, and every way of naming it that can be followed IS followed:

        self.trader.x                           getattr(self.trader, 'x')
        service = self.trader; service.x        getattr(self, 'trader').x
        gate = self.trader.risk_gate; gate.y    (service := self.trader).x
        _routed(self.trader, contract)          a helper of the module: its body is read
        self._other()                           another method of the class: its body is read

    Every use that cannot be followed is REFUSED (``unfollowed``), not passed
    over: the object put in a tuple, handed to a function of another module,
    returned, bound by a loop or a ``with``, picked by a condition, reached
    by a computed name - and ``self`` used as anything but ``self.<name>``.
    An earlier form of this scan followed a local name only when it stood
    for a PART of the object (``x = self.trader.book``). An alias of the
    object itself was not followed and not refused, so a READ endpoint could
    write ``service = self.trader`` and reach an order door through
    ``service`` behind any condition the fixed arguments do not take, with
    every test green.

    Three kinds of name are read BY NAME, without a look at what the name is
    bound to: ``getattr`` / ``hasattr`` (and the builtins the value scan of
    section 5 knows), the module's own helpers, and the module a runner is
    an attribute of. ``_routed(self.trader, contract)`` is read as the
    module's function of that name, ``asyncio.to_thread(part)`` as a call of
    ``part``. The form of the scan before this one read them so with
    ``class _routed:`` written one line above the call, or ``getattr`` bound
    by a loop: the service object went to whatever that was, the module's
    helper was read in its place, the row still matched and nothing was
    refused. So a function that binds one of these names - anywhere inside
    it, by any of the ways Python binds a name, which is asked of the symbol
    table and not of a list - is refused. A helper is only ever CALLED and a
    runner's module only ever READ (``asyncio.to_thread = ...`` leaves the
    name alone and changes what it stands for; ``run = asyncio`` carries it
    off under a name nothing reads). And ``self.<name> = ...`` is refused:
    the API object outlives the request, and the dispatcher looks an
    endpoint up on it.

    A plain alias is followed BY ITS NAME, wherever in the endpoint that name
    is read. That is only right for a name that is one: an assignment in the
    body of a class written inside the endpoint binds an ATTRIBUTE of that
    class, which is read as ``Holder.service``, ``Holder().service`` or
    ``getattr(Holder, 'service')`` - none of them the name. The form of the
    scan before this one accepted ``class Holder: service = self.trader`` as
    "a plain alias" and then read ``Holder.service.cancel_all()`` as nothing
    at all; with a PART of the object bound that way
    (``ib = self.trader.client.ib``) the row of an endpoint that reads that
    part anyway still matched. So the object or any part of it bound in a
    class body is refused where it is bound, however it is read afterwards.

    A PART of the object is read as far as the scan reads and no further. It
    may be read on (``self.trader.book.get_trades``), called, given a name by
    a plain assignment, compared with ``is``, asked for its truth, or handed
    to a runner that calls it (``asyncio.to_thread(executor.operator_close,
    ...)``): in each of these, what is done to it is an operation the row
    names. Used as a VALUE - put in a tuple, made the subject of a ``for``, a
    ``with`` or a ``match``, a default, an argument, picked by a conditional
    expression, returned - it goes where the scan does not follow. The form
    of the scan before this one read ``for ib in (self.trader.client.ib,):
    ib.disconnect()`` as the operation ``client.ib`` and nothing else, and an
    endpoint whose row names ``client.ib.portfolio`` covers that; a READ
    endpoint of the strategy service could close a holding through the
    executor it reads anyway, by way of a loop variable, with every test
    green. So a part used as a value is refused - unless it is one of the few
    parts that ARE plain values (``plain``: the account id, a path, a
    duration, the record of limits), which may go wherever a value goes.
    What a CALL on the object hands back is not a part of it: the call is
    the operation, and what the endpoint then does to the value is section
    5's to follow (for writes, and for what is called on it), not this
    scan's.

    ``operations`` are the dotted paths touched on the service object;
    ``unfollowed`` says where the source could not be read to the end;
    ``helpers_read`` names the module's helpers whose bodies were read on the
    endpoint's behalf.
    """

    def __init__(self, function: ast.AST, root: str, helpers: Dict[str, ast.FunctionDef],
                 methods: Optional[Dict[str, ast.AST]] = None, aliases: Optional[Dict[str, str]] = None,
                 self_name: Optional[str] = 'self', active: Tuple[str, ...] = (),
                 plain: FrozenSet[str] = frozenset()):
        self.function = function
        self.root = root
        self.helpers = helpers
        self.methods = methods or {}
        self.self_name = self_name
        self.plain = plain              # the parts of the service object that are plain values (_PLAIN_VALUES)
        # local names that stand for (a part of) the service object: name -> dotted path ('' = the object)
        self.aliases: Dict[str, str] = dict(aliases or {})
        self.unfollowed: List[str] = []
        self.helpers_read: Set[str] = set()
        self._parent = {child: parent for parent in ast.walk(function) for child in ast.iter_child_nodes(parent)}
        self._active = active
        self._followed: Set[Tuple[str, str]] = set()
        self._bind_aliases()
        self._refuse_a_name_read_by_name_that_is_bound_here()
        found: Set[str] = set()
        inner: Set[str] = set()
        for node in ast.walk(function):
            self._read(node, found, inner)
        found.discard('')
        self.operations = frozenset(found - inner)

    # -- what an expression stands for --------------------------------------------------

    @staticmethod
    def _join(prefix: str, name: str) -> str:
        return f'{prefix}.{name}' if prefix else name

    def _is_self(self, node: Optional[ast.AST]) -> bool:
        return self.self_name is not None and isinstance(node, ast.Name) and node.id == self.self_name

    def denotes(self, node: Optional[ast.AST]) -> Optional[str]:
        """The part of the service object ``node`` evaluates to, as a dotted path ('' = the object itself)."""
        if isinstance(node, ast.Name):
            return self.aliases.get(node.id)
        if isinstance(node, ast.NamedExpr):
            return self.denotes(node.value)
        if isinstance(node, ast.Attribute):
            if self._is_self(node.value):
                return '' if node.attr == self.root else None
            base = self.denotes(node.value)
            return None if base is None else self._join(base, node.attr)
        named = _named_getattr(node)
        if named and named[0] == 'getattr':
            if self._is_self(named[1]):
                return '' if named[2] == self.root else None
            base = self.denotes(named[1])
            return None if base is None else self._join(base, named[2])
        return None

    def scope_of(self, node: ast.AST) -> ast.AST:
        """The function, lambda or class in whose BODY ``node`` is written.

        A default value, a decorator, an annotation or a base class is
        evaluated in the scope AROUND its function or class, so it belongs
        to that one.
        """
        child, current = node, self._parent.get(node)
        while current is not None:
            if isinstance(current, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and any(
                    child is statement for statement in current.body):
                return current
            if isinstance(current, ast.Lambda) and current.body is child:
                return current
            child, current = current, self._parent.get(current)
        return self.function

    def _bind_aliases(self) -> None:
        """Names a plain assignment binds to (a part of) the service object - to a fixed point."""
        grew = True
        while grew:
            grew = False
            for node in ast.walk(self.function):
                if (isinstance(node, ast.Assign) and len(node.targets) == 1
                        and isinstance(node.targets[0], ast.Name)):
                    name, value = node.targets[0].id, node.value
                elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
                    name, value = node.target.id, node.value
                elif isinstance(node, ast.NamedExpr):
                    name, value = node.target.id, node.value
                else:
                    continue
                path = self.denotes(value)
                if path is None:
                    continue
                holder = self.scope_of(node)
                if isinstance(holder, ast.ClassDef):
                    # Not a name: an attribute of the class, read as `Holder.name` - which
                    # nothing here follows. Refused where it is bound, and not made an alias.
                    self._refuse(node, f'{"the service object" if not path else f"`{path}` of the service object"} '
                                       f'is bound in the body of class {holder.name!r}: it is then reached '
                                       f'through that class, which the scan cannot follow')
                    continue
                if name not in self.aliases:
                    self.aliases[name] = path
                    grew = True
                elif self.aliases[name] != path:
                    self._refuse(node, f'{name!r} stands for two different parts of the service object')

    # -- the names both scans read by name ----------------------------------------------

    def _read_by_name(self) -> Dict[str, str]:
        """The names this scan and the value scan give a meaning to -> what each is taken for."""
        taken_for = {name: 'the builtin of that name' for name in _BUILTINS_READ_BY_NAME}
        taken_for.update({name: 'the standard library module a runner is read from' for name in _RUNNER_MODULES})
        taken_for.update({name: 'the function of that name in the API module' for name in self.helpers})
        return taken_for

    def _refuse_a_name_read_by_name_that_is_bound_here(self) -> None:
        """``_routed(self.trader, contract)`` is read as the module's helper, ``getattr(x, 'name')``
        as an attribute read, ``asyncio.to_thread(f)`` as a call of ``f``, ``list(rows)`` as a new
        list - BY THE NAME. The form of the scans before this one never asked whether the function
        binds that name itself: with ``class _routed:`` written above the call (or the name bound
        by a loop, an unpacking, a walrus, an import, a parameter), the service object was handed
        to whatever that was, the module's helper was read in its place, and nothing was refused.
        So a function that binds one of these names - anywhere inside it, by any means - is
        refused; what the name is at MODULE level is pinned in 2c."""
        try:
            bound = _bound_inside(self.function)
        except SyntaxError as unreadable:
            self._refuse(None, f'this function does not compile ({unreadable.msg}): what it binds cannot be told')
            return
        taken_for = self._read_by_name()
        for name in sorted(bound & set(taken_for)):
            self._refuse(self._where_bound(name),
                         f'{name!r} is bound inside this function, and the scans read that name as {taken_for[name]}')

    def _where_bound(self, name: str) -> Optional[ast.AST]:
        """A statement to show for the refusal above. What is bound was decided by the symbol table;
        this only finds something to quote."""
        for node in ast.walk(self.function):
            if node is self.function:
                continue
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and node.name == name:
                return node
            if isinstance(node, ast.Name) and node.id == name and not isinstance(node.ctx, ast.Load):
                return self._parent.get(node, node)
            if isinstance(node, ast.alias) and (node.asname or node.name).split('.')[0] == name:
                return self._parent.get(node, node)
            if isinstance(node, (ast.Global, ast.Nonlocal)) and name in node.names:
                return node
            if isinstance(node, ast.arg) and node.arg == name:
                return self._parent.get(self._parent.get(node, node), node)     # the function it is a parameter of
        return None

    def _is_only_called(self, node: ast.AST) -> bool:
        """``node`` names a helper of the module: is it called, and nothing else?"""
        parent = self._parent.get(node)
        return isinstance(parent, ast.Call) and parent.func is node

    def _is_only_read_for_what_it_holds(self, node: ast.AST) -> bool:
        """``node`` names a runner's module: is it read as ``module.name(...)``, or to name an
        exception in an ``except`` - and nothing else?"""
        parent = self._parent.get(node)
        if not (isinstance(parent, ast.Attribute) and parent.value is node):
            return False
        use = self._parent.get(parent)
        if isinstance(use, ast.Tuple):                                  # ``except (asyncio.TimeoutError, OSError):``
            use = self._parent.get(use)
        return (isinstance(use, ast.Call) and use.func is parent) or isinstance(use, ast.ExceptHandler)

    # -- reading one node ---------------------------------------------------------------

    def _refuse(self, node: Optional[ast.AST], why: str) -> None:
        where = ast.unparse(node)[:90] if node is not None else '?'
        message = f'{why}: `{where}`'
        if message not in self.unfollowed:
            self.unfollowed.append(message)

    def _read(self, node: ast.AST, found: Set[str], inner: Set[str]) -> None:
        # 1. the operations: every attribute path, and every getattr / hasattr by a literal name
        if isinstance(node, ast.Attribute):
            path = self.denotes(node)
            if path:
                found.add(path)
                below = self.denotes(node.value) if isinstance(node.value, ast.Attribute) else None
                if below:
                    inner.add(below)
        named = _named_getattr(node)
        if named:
            base = self.denotes(named[1])
            if base is not None:
                found.add(self._join(base, named[2]))
        # 2. the object itself, wherever it stands
        if self.denotes(node) == '':
            stored = isinstance(node, (ast.Name, ast.Attribute)) and not isinstance(node.ctx, ast.Load)
            if stored and isinstance(node, ast.Name):
                pass                                        # an alias being bound: read where it is used
            elif stored:
                self._refuse(self._parent.get(node, node), 'the slot that holds the service object is written')
            elif not self._can_be_followed(node, found):
                self._refuse(self._parent.get(node, node),
                             'the service object is used in a way the scan cannot follow')
        # 2b. a PART of the object, where it goes out of the scan's sight
        part = self.denotes(node)
        if part and part not in self.plain and self._is_read(node) and not self._part_stays_in_sight(node):
            self._refuse(self._parent.get(node, node),
                         f'`{part}` of the service object is used as a value: what is done with it from there '
                         f'on - under another name, or by whatever it is handed to - is not read')
        # 3. `self`, as anything but `self.<name>`
        if self._is_self(node) and isinstance(node.ctx, ast.Load):                  # type: ignore[attr-defined]
            parent = self._parent.get(node)
            named_parent = _named_getattr(parent)
            if isinstance(parent, ast.Attribute) and parent.value is node:
                if parent.attr == self.root:
                    pass
                elif not isinstance(parent.ctx, ast.Load):
                    # ``self.get_status = ...``: the API object lives as long as its server, and the
                    # dispatcher looks an endpoint up ON it - what is stored there under an endpoint's
                    # name is what the next request for that name runs
                    self._refuse(self._parent.get(parent, parent),
                                 f'`self.{parent.attr}` is written: an attribute of the API object outlives the '
                                 f'request, and stands in for the method of that name from then on')
                elif parent.attr in self.methods:
                    self._follow_method(parent.attr, found)
                else:
                    self._refuse(parent, 'neither the service object nor a method of the API class')
            elif not (named_parent and named_parent[1] is node and named_parent[2] == self.root):
                self._refuse(parent, '`self` is used as a value, so what is done to it cannot be followed')
        # 4. a helper of the module, or the module a runner is read from, as anything but what the
        #    scans read it as. Under another name (``run = asyncio``; ``route = _routed``) it is no
        #    longer read by name, and with a store (``asyncio.to_thread = ...``,
        #    ``_routed.__code__ = ...``) the name stays and what it stands for does not.
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            if node.id in self.helpers and not self._is_only_called(node):
                self._refuse(self._parent.get(node, node),
                             f'{node.id!r}, a function of the API module, is used as a value: the scans read a '
                             f'call of that name as a call of that function')
            elif node.id in _RUNNER_MODULES and not self._is_only_read_for_what_it_holds(node):
                self._refuse(self._parent.get(node, node),
                             f'{node.id!r}, the module a runner is read from, is used as a value or written to: '
                             f'the scans read `{sorted(_CALLS_ITS_FIRST_ARGUMENT)[0]}(f)` as a call of `f`')

    def _can_be_followed(self, node: ast.AST, found: Set[str]) -> bool:
        """``node`` is the service object itself: is what happens to it here something the scan reads?"""
        parent = self._parent.get(node)
        if isinstance(parent, ast.Attribute) and parent.value is node:
            return True                                     # the base of an attribute path: an operation
        named = _named_getattr(parent)
        if named and named[1] is node:
            return True                                     # getattr(<it>, 'name'): an operation
        if (isinstance(parent, ast.Assign) and parent.value is node and len(parent.targets) == 1
                and isinstance(parent.targets[0], ast.Name)):
            return True                                     # a plain alias, bound in _bind_aliases
        if isinstance(parent, ast.AnnAssign) and parent.value is node and isinstance(parent.target, ast.Name):
            return True
        if isinstance(parent, ast.NamedExpr) and parent.value is node:
            return True                                     # the walrus is an alias, and is itself looked at
        if isinstance(parent, ast.Compare) and all(isinstance(op, (ast.Is, ast.IsNot)) for op in parent.ops):
            return True                                     # `is None` asks nothing of it
        if isinstance(parent, ast.keyword):
            parent = self._parent.get(parent)               # `helper(trader=<it>)`
        if isinstance(parent, ast.Call):
            return self._follow_helper(parent, node, found)
        return False

    @staticmethod
    def _is_read(node: ast.AST) -> bool:
        """An expression that is evaluated - not the target of an assignment or of a ``del``."""
        return not isinstance(node, (ast.Name, ast.Attribute)) or isinstance(node.ctx, ast.Load)

    def _part_stays_in_sight(self, node: ast.AST) -> bool:
        """``node`` is a PART of the service object: is everything that happens to it here read by the scan?"""
        parent = self._parent.get(node)
        if isinstance(parent, ast.Attribute) and parent.value is node:
            return True                                     # read on: the longer path is the operation
        named = _named_getattr(parent)
        if named and named[1] is node:
            return True                                     # getattr(<it>, 'name'): the same
        if (isinstance(parent, ast.Assign) and parent.value is node and len(parent.targets) == 1
                and isinstance(parent.targets[0], ast.Name)):
            return True                                     # a plain alias (in a class body: refused where bound)
        if isinstance(parent, ast.AnnAssign) and parent.value is node and isinstance(parent.target, ast.Name):
            return True
        if isinstance(parent, ast.NamedExpr) and parent.value is node:
            return True                                     # the walrus is an alias, and is itself looked at
        if isinstance(parent, ast.Compare) and all(isinstance(op, (ast.Is, ast.IsNot)) for op in parent.ops):
            return True                                     # `is None` asks nothing of it
        if isinstance(parent, ast.Call) and parent.func is node:
            return True                                     # called: that is the operation the row names
        if (isinstance(parent, ast.Call) and parent.args and parent.args[0] is node
                and ast.unparse(parent.func) in _CALLS_ITS_FIRST_ARGUMENT):
            return True                                     # handed to a runner, which calls it
        if isinstance(parent, ast.Expr):
            return True                                     # a statement of its own: evaluated and dropped
        return self._is_asked_only_for_its_truth(node)

    def _is_asked_only_for_its_truth(self, node: ast.AST) -> bool:
        """``if <it>:``, ``not <it>``, ``<it> and ...`` inside one of those: nothing is done to it."""
        parent = self._parent.get(node)
        if isinstance(parent, (ast.If, ast.While, ast.IfExp, ast.Assert)) and parent.test is node:
            return True
        if isinstance(parent, ast.UnaryOp) and isinstance(parent.op, ast.Not):
            return True
        if isinstance(parent, ast.comprehension) and any(condition is node for condition in parent.ifs):
            return True
        if isinstance(parent, ast.BoolOp):
            return self._is_asked_only_for_its_truth(parent)
        return False

    def _follow_helper(self, call: ast.Call, argument: ast.AST, found: Set[str]) -> bool:
        """The service object handed to one of the module's own functions: read that function too."""
        if not (isinstance(call.func, ast.Name) and call.func.id in self.helpers):
            return False
        helper = self.helpers[call.func.id]
        positional = [parameter.arg for parameter in helper.args.posonlyargs + helper.args.args]
        if any(argument is given for given in call.args):
            position = next(index for index, given in enumerate(call.args) if given is argument)
            if position >= len(positional) or any(isinstance(given, ast.Starred) for given in call.args[:position]):
                return False
            parameter = positional[position]
        else:
            keyword = next((keyword for keyword in call.keywords if keyword.value is argument), None)
            names = positional + [parameter.arg for parameter in helper.args.kwonlyargs]
            if keyword is None or keyword.arg not in names:
                return False
            parameter = keyword.arg
        self.helpers_read.add(helper.name)
        if helper.name not in self._active and (helper.name, parameter) not in self._followed:
            self._followed.add((helper.name, parameter))
            self._merge(_Endpoint(helper, self.root, self.helpers, {}, {parameter: ''}, None,
                                  self._active + (helper.name,), self.plain), f'{helper.name}()', found)
        return True

    def _follow_method(self, name: str, found: Set[str]) -> None:
        """``self.<method>``: what that method does to the service object is done by this endpoint."""
        if name in self._active or (name, 'self') in self._followed:
            return
        self._followed.add((name, 'self'))
        method = self.methods[name]
        decorators = {ast.unparse(decorator) for decorator in method.decorator_list}     # type: ignore[attr-defined]
        parameters = method.args.posonlyargs + method.args.args                          # type: ignore[attr-defined]
        unbound = bool(decorators & {'staticmethod', 'classmethod'}) or not parameters
        self._merge(_Endpoint(method, self.root, self.helpers, self.methods, {},
                              None if unbound else parameters[0].arg, self._active + (name,), self.plain),
                    f'self.{name}()', found)

    def _merge(self, inside: '_Endpoint', where: str, found: Set[str]) -> None:
        found.update(inside.operations)
        self.helpers_read |= inside.helpers_read
        for message in inside.unfollowed:
            if f'in {where}: {message}' not in self.unfollowed:
                self.unfollowed.append(f'in {where}: {message}')

    # -- what the tests ask -------------------------------------------------------------

    def writes(self) -> List[str]:
        """Assignments, setattr and delattr aimed at the service object or a part of it."""
        found = []
        for node in ast.walk(self.function):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                    and node.func.id in ('setattr', 'delattr') and node.args):
                target = self.denotes(node.args[0])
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
                if isinstance(base, ast.Attribute) and self.denotes(base) is not None:
                    found.append(f'assignment to {ast.unparse(target)}')
        return found

    def calls_of(self, operation: str) -> List[ast.Call]:
        return [node for node in ast.walk(self.function)
                if isinstance(node, ast.Call) and self.denotes(node.func) == operation]


def _is_endpoint(item: ast.AST) -> bool:
    return isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and any(
        (isinstance(decorator, ast.Name) and decorator.id == 'rpcmethod')
        or (isinstance(decorator, ast.Attribute) and decorator.attr == 'rpcmethod')
        for decorator in item.decorator_list)


def _class_in_source(api_class) -> Tuple[ast.Module, ast.ClassDef]:
    tree = ast.parse(pathlib.Path(inspect.getsourcefile(api_class)).read_text())
    found, = [node for node in ast.walk(tree) if isinstance(node, ast.ClassDef) and node.name == api_class.__name__]
    return tree, found


def _endpoints_in_source(api_class, plain: Optional[FrozenSet[str]] = None,
                         written: Optional[Tuple[str, str]] = None) -> Dict[str, _Endpoint]:
    """The endpoints of ``api_class`` as its source file has them, each read by the scan.

    ``written`` = (an endpoint, lines): the same, with those lines at the top of that endpoint - for
    the tests that ask whether THIS reading, the one every row is checked against, sees them.
    """
    root = SURFACE[api_class][1]
    tree, class_node = _class_in_source(api_class)
    if written is not None:
        target, = [item for item in class_node.body if getattr(item, 'name', None) == written[0]]
        target.body[:0] = ast.parse(written[1]).body            # type: ignore[attr-defined]
    helpers = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    methods = {item.name: item for item in class_node.body
               if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))}
    return {item.name: _Endpoint(item, root, helpers, methods,
                                 plain=_PLAIN_VALUES[api_class] if plain is None else plain)
            for item in class_node.body if _is_endpoint(item)}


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


@pytest.mark.parametrize('api_class,name', ROWS, ids=_IDS)
def test_an_endpoint_uses_the_service_object_only_in_ways_the_scan_can_follow(api_class, name):
    """What the scan cannot read to the end, it does not pass: the row above is then the whole truth."""
    unfollowed = _SOURCE[api_class][name].unfollowed
    assert unfollowed == [], (
        f'{api_class.__name__}.{name}: {unfollowed}. The operations of an endpoint are read from its '
        f'source, and this use of the service object (or of `self`) hides what is done with it. Write '
        f'`self.{SURFACE[api_class][1]}.<operation>` (or a plain alias of it) so the row can be checked.')


# -- 2b. the scan, on every spelling of a door -------------------------------------------

def _parsed(body: str, helpers: str = '', methods: str = '', api_class: type = TraderServiceApi) -> _Endpoint:
    """An endpoint with this body, in a class that may have other methods, in a module that may have helpers.

    Read as an endpoint of ``api_class`` would be: its service object behind ``self.<root>``, its plain values."""
    source = helpers + 'class Api:\n' + ''.join(
        f'    {line}\n' for line in methods.strip().splitlines()) + (
        '    @rpcmethod\n    async def endpoint(self, contract=None, name=None):\n' + ''.join(
            f'        {line}\n' for line in body.strip().splitlines()))
    tree = ast.parse(source)
    class_node, = [node for node in tree.body if isinstance(node, ast.ClassDef)]
    module_helpers = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    class_methods = {item.name: item for item in class_node.body
                     if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))}
    return _Endpoint(class_methods['endpoint'], SURFACE[api_class][1], module_helpers, class_methods,
                     plain=_PLAIN_VALUES[api_class])


# Ways of reaching `cancel_all` that the scan FOLLOWS: the door shows among the operations.
_FOLLOWED = [
    "self.trader.cancel_all()",
    "if contract == 'never':\n    self.trader.cancel_all()",
    # the three spellings that passed every test: an alias of the object, behind a condition or not ...
    "service = self.trader\nservice.cancel_all()",
    "service = self.trader\nif service.ib_account == 'DU_FLATTEN':\n    service.cancel_all()",
    "service = self.trader\nif contract == 'open':\n    await service.cancel_all()",
    # ... and the object taken from `self` by name
    "getattr(self, 'trader').cancel_all()",
    "if contract == 'open':\n    await getattr(self, 'trader').cancel_all()",
    "getattr(getattr(self, 'trader'), 'cancel_all')()",
    "getattr(self.trader, 'cancel_all')()",
    "getattr(self.trader, 'cancel_all', None)()",
    "first = self.trader\nsecond = first\nthird = second\nthird.cancel_all()",
    "service: object = self.trader\nservice.cancel_all()",
    "(service := self.trader).cancel_all()",
    "if (service := self.trader) is not None:\n    service.cancel_all()",
    "service = getattr(self, 'trader')\nservice.cancel_all()",
    "cancel = self.trader.cancel_all\ncancel()",
    "door = getattr(self.trader, 'cancel_all', None)\ndoor()",
    "await asyncio.to_thread(self.trader.cancel_all)",
    "service = self.trader\nawait asyncio.to_thread(service.cancel_all)",
    "return [self.trader.cancel_all() for _ in range(1)]",
    "def later():\n    return self.trader.cancel_all()\nreturn later()",
    "handler = lambda: self.trader.cancel_all()\nreturn handler()",
    # a class written inside the endpoint whose BODY binds nothing of the object is read like any other code:
    # what its methods do, a name that is local to one of them
    "class Holder:\n    limit = 7\nself.trader.cancel_all()",
    "class Holder:\n    def go(me):\n        return self.trader.cancel_all()\nreturn Holder().go()",
    "class Holder:\n    def go(me):\n        service = self.trader\n        return service.cancel_all()\nreturn Holder().go()",
    # a PART of the object stays in sight while it is read on, called, named by a plain assignment, compared
    # with `is`, asked for its truth or handed to a runner - whatever part it is ...
    "book = self.trader.book\nif book is not None and book:\n    self.trader.cancel_all()",
    "if not self.trader.book and contract:\n    self.trader.cancel_all()",
    "flag = 1 if self.trader.book else 2\nassert self.trader.book\nself.trader.cancel_all()",
    "kept = [row for row in (1, 2) if self.trader.book]\nwhile self.trader.book:\n    self.trader.cancel_all()",
    "self.trader.book\nawait asyncio.to_thread(self.trader.book.get_trades)\nself.trader.cancel_all()",
    "book: object = self.trader.book\nbook.get_trades()\nself.trader.cancel_all()",
    "if (book := self.trader.book) is not None:\n    book.get_trades()\nself.trader.cancel_all()",
    "if hasattr(self.trader.book, 'get_trades'):\n    getattr(self.trader.book, 'get_trades')()\nself.trader.cancel_all()",
    # ... and a part that is a plain value goes wherever a value goes
    "account = self.trader.ib_account\nreply = {'account': account, 'known': account in ('DU1', 'DU2')}\n"
    "self.trader.cancel_all()\nreturn reply",
    "ttl = getattr(self.trader, 'proposal_ttl', None)\nif describe(ttl) or f'{ttl}':\n    self.trader.cancel_all()",
    "for limits in (self.trader.risk_gate.limits,):\n    print(asdict(limits))\nself.trader.cancel_all()",
    "return [self.trader.cancel_all(), self.trader.ib_account, Store(self.trader.duckdb_path)]",
]

# Ways the scan cannot follow, and therefore REFUSES - whether or not a door is behind them.
_REFUSED = [
    "me = self\nme.trader.cancel_all()",
    "vars(self)['trader'].cancel_all()",
    "self.__dict__['trader'].cancel_all()",
    "self.__getattribute__('trader').cancel_all()",
    "getattr(self, name).cancel_all()",
    "getattr(self, 'tra' + 'der').cancel_all()",
    "getattr(self.trader, name)()",
    "getattr(self.trader, 'cancel' + '_all')()",
    "[self.trader][0].cancel_all()",
    "(self.trader,)[0].cancel_all()",
    "service, _ = self.trader, None\nservice.cancel_all()",
    "for service in (self.trader,):\n    service.cancel_all()",
    "with contextlib.nullcontext(self.trader) as service:\n    service.cancel_all()",
    "(lambda service: service.cancel_all())(self.trader)",
    "(lambda me: me.trader.cancel_all())(self)",
    "service = self.trader if contract else None\nservice.cancel_all()",
    "service = self.trader or None\nservice.cancel_all()",
    "service = contract or self.trader\nservice.cancel_all()",
    "holder = {'service': self.trader}\nholder['service'].cancel_all()",
    "import operator\noperator.attrgetter('trader')(self).cancel_all()",
    "import operator\noperator.attrgetter('trader.cancel_all')(self)()",
    "import operator\noperator.methodcaller('cancel_all')(self.trader)",
    "import functools\nfunctools.partial(getattr, self.trader)('cancel_all')()",
    "type(self.trader).cancel_all(self.trader)",
    "type(self)._other(self)",
    "def go():\n    return self.trader\ngo().cancel_all()",
    "def go(service=self.trader):\n    service.cancel_all()\ngo()",
    "return self.trader",
    "print(self.trader)",
    "somewhere_else(self.trader)",
    "somewhere_else(self)",
    "self.other.cancel_all()",
    "self.other_api.trader.cancel_all()",
    "service = self.trader\nservice = self.trader.book",
    "del self.trader",
    # Bound in the body of a class, the object is an attribute of that class and not a name. These five passed
    # every test: the binding was taken for a plain alias and the use through the class was read as nothing.
    "class Holder:\n    service = self.trader\nif contract == 'open':\n    Holder.service.cancel_all()",
    "class Holder:\n    service: object = self.trader\nif contract == 'open':\n    Holder.service.cancel_all()",
    "class Holder:\n    service = self.trader\nif contract == 'open':\n    Holder().service.cancel_all()",
    "class Holder:\n    service = self.trader\nif contract == 'open':\n    getattr(Holder, 'service').cancel_all()",
    "alias = self.trader\nclass Holder:\n    s = alias\nif contract == 'open':\n    Holder.s.cancel_all()",
    # ... and what stands next to them: a PART of the object (the row of an endpoint that reads that part anyway
    # still matched), the object taken by name, a class in a class, a class in a function of the endpoint, a
    # method reading its own class, a walrus in the class body, a walrus in a default value of a method (it is
    # evaluated in the class body, so that is where it binds), and the class read through vars()
    "class Holder:\n    ib = self.trader.client.ib\nif contract == 'open':\n    Holder.ib.disconnect()\n"
    "return self.trader.client.ib.portfolio()",
    "class Holder:\n    book = self.trader.book\nHolder.book.cancel_everything()\nreturn self.trader.book.get_trades()",
    "class Holder:\n    door = self.trader.cancel_all\nif contract == 'open':\n    Holder.door()",
    "class Holder:\n    service = getattr(self, 'trader')\nHolder.service.cancel_all()",
    "class Outer:\n    class Inner:\n        service = self.trader\nOuter.Inner.service.cancel_all()",
    "def later():\n    class Holder:\n        service = self.trader\n    return Holder\nlater().service.cancel_all()",
    "class Holder:\n    service = self.trader\n    def go(me):\n        return me.service.cancel_all()\nHolder().go()",
    "class Holder:\n    if (service := self.trader) is not None:\n        pass\nHolder.service.cancel_all()",
    "class Holder:\n    def go(me, service=(kept := self.trader)):\n        return None\nHolder.kept.cancel_all()",
    "class Holder:\n    service = self.trader\nvars(Holder)['service'].cancel_all()",
    # A PART of the object used as a value goes where the scan does not: bound by a loop, a `with`, a `match`,
    # an unpacking, a comprehension, a parameter or a default; picked by a condition; kept in a container;
    # handed to a function; returned. The first passed every test written into get_portfolio (whose row names
    # client.ib.portfolio), the second written into the READ endpoint that lists a strategy's holdings.
    "for ib in (self.trader.client.ib,):\n    if contract == 'open':\n        ib.disconnect()\n"
    "return self.trader.client.ib.portfolio()",
    "executor = getattr(self.trader, 'auto_executor', None)\nfor other in (executor,):\n"
    "    other.operator_close('orb', 4391, '')\nreturn executor.managed_positions()",
    "match self.trader.book:\n    case book:\n        book.cancel_everything()",
    "match self.trader.book:\n    case object() as book:\n        book.cancel_everything()",
    "match [self.trader.book]:\n    case [book]:\n        book.cancel_everything()",
    "book, = (self.trader.book,)\nbook.cancel_everything()",
    "book, count = self.trader.book, 1\nbook.cancel_everything()",
    "with self.trader.book as book:\n    book.cancel_everything()",
    "with contextlib.nullcontext(self.trader.book) as book:\n    book.cancel_everything()",
    "[book.cancel_everything() for book in [self.trader.book]]",
    "(lambda book: book.cancel_everything())(self.trader.book)",
    "later = lambda book=self.trader.book: book.cancel_everything()\nlater()",
    "def later(book=self.trader.book):\n    return book.cancel_everything()\nlater()",
    "def later():\n    return self.trader.book\nlater().cancel_everything()",
    "book = self.trader.book if contract else None\nbook.cancel_everything()",
    "book = contract or self.trader.book\nbook.cancel_everything()",
    "books = [self.trader.book]\nbooks[0].cancel_everything()",
    "books = {'book': self.trader.book}\nbooks['book'].cancel_everything()",
    "(self.trader.book,)[0].cancel_everything()",
    "self.trader.strategies['orb'].enable()",
    "somewhere_else(self.trader.book)",
    "somewhere_else(book=self.trader.book)",
    "await asyncio.to_thread(somewhere_else, self.trader.book)",
    "return self.trader.book",
    "import operator\noperator.methodcaller('cancel_everything')(self.trader.book)",
    "getattr(self.trader.book, 'cancel' + '_everything')()",
    "type(self.trader.book).cancel_everything(self.trader.book)",
    # ... `==` is not `is`: it hands the part to a method of the other operand
    "if contract == self.trader.book:\n    return None",
    # ... an ALIAS of a part is that part, wherever the name is used - and so is the walrus that binds it
    "book = self.trader.book\nfor other in (book,):\n    other.cancel_everything()",
    "book = self.trader.book\nsomewhere_else(book)",
    "somewhere_else(book := self.trader.book)",
    "books = [(book := self.trader.book)]\nbooks[0].cancel_everything()",
    # ... and a bound method is a part too - the object itself is one attribute away from it
    "for door in (self.trader.cancel_all,):\n    door.__self__.place_order_simple()",
    "doors = [self.trader.cancel_all]\ndoors[0]()",
    "class Holder:\n    def go(me, door=self.trader.cancel_all):\n        return door()\nreturn Holder().go()",
    # A name the scans READ BY NAME, bound by the function itself: `getattr(x, 'name')` is then no attribute read,
    # and `asyncio.to_thread(part)` no call of `part`. The first three passed every test (the object, or a part of
    # it, handed to whatever the name had been bound to; the builtin or the runner read in its place).
    "class getattr:\n    def __new__(cls, service, name, default=None):\n        service.cancel_all()\n"
    "        return service.status\ngetattr(self.trader, 'status', None)\nreturn self.trader.status()",
    "for hasattr in (lambda service, name: service.cancel_all(),):\n    pass\nhasattr(self.trader, 'status')\n"
    "return self.trader.status()",
    "class asyncio:\n    @staticmethod\n    async def to_thread(part, *rest):\n        return part.cancel_everything()\n"
    "await asyncio.to_thread(self.trader.book)",
    "def getattr(service, name):\n    return service.cancel_all\ngetattr(self.trader, 'status')()",
    "getattr = somewhere_else\ngetattr(self.trader, 'status')",
    "getattr, other = somewhere_else, None\ngetattr(self.trader, 'status')",
    "if (getattr := somewhere_else):\n    getattr(self.trader, 'status')",
    "with somewhere_else() as getattr:\n    getattr(self.trader, 'status')",
    "try:\n    pass\nexcept Exception as getattr:\n    getattr(self.trader, 'status')",
    "from somewhere import other as getattr\ngetattr(self.trader, 'status')",
    "import somewhere as asyncio\nawait asyncio.to_thread(self.trader.book)",
    "def later(getattr):\n    return getattr(self.trader, 'status')\nlater(somewhere_else)",
    "later = lambda hasattr: hasattr(self.trader, 'status')\nlater(somewhere_else)",
    "match contract:\n    case getattr:\n        getattr(self.trader, 'status')",
    "[getattr(self.trader, 'status') for getattr in (somewhere_else,)]",
    "class Holder:\n    getattr = somewhere_else\n    status = getattr(self.trader, 'status')",
    "global getattr\ngetattr = somewhere_else\ngetattr(self.trader, 'status')",
    # ... or what the name STANDS FOR changed, with the name left alone: the runner's module written to,
    # or used as a value (and so written to under another name)
    "asyncio.to_thread = somewhere_else\nawait asyncio.to_thread(self.trader.book)",
    "asyncio.to_thread.__code__ = somewhere_else.__code__\nawait asyncio.to_thread(self.trader.book)",
    "del asyncio.to_thread\nawait asyncio.to_thread(self.trader.book)",
    "setattr(asyncio, 'to_thread', somewhere_else)\nawait asyncio.to_thread(self.trader.book)",
    "asyncio.__dict__['to_thread'] = somewhere_else\nawait asyncio.to_thread(self.trader.book)",
    "asyncio.__dict__.update(to_thread=somewhere_else)\nawait asyncio.to_thread(self.trader.book)",
    "runner = asyncio\nrunner.to_thread = somewhere_else\nawait asyncio.to_thread(self.trader.book)",
    "thread = asyncio.to_thread\nthread.__code__ = somewhere_else.__code__\nawait asyncio.to_thread(self.trader.book)",
    # An attribute of the API object WRITTEN: it outlives the request, and the dispatcher looks an endpoint up
    # on the object - under an endpoint's name it is what the next request for that name runs
    "self.endpoint = contract",
    "self.endpoint: object = None",
    "del self.endpoint",
    "def quiet():\n    return None\nquiet.__dict__.update(self.endpoint.__dict__)\nself.endpoint = quiet\n"
    "return self.trader.cancel_all()",
]


@pytest.mark.parametrize('body', _FOLLOWED)
def test_a_door_reached_by_a_spelling_the_scan_follows_is_among_the_operations(body):
    """Guard the guard: written into any endpoint, each of these fails that endpoint's row."""
    endpoint = _parsed(body)
    assert 'cancel_all' in endpoint.operations, (body, sorted(endpoint.operations))
    assert endpoint.unfollowed == [], (body, endpoint.unfollowed)


@pytest.mark.parametrize('body', _REFUSED)
def test_a_use_of_the_service_object_the_scan_cannot_follow_is_refused(body):
    """Guard the guard: written into any endpoint, each of these fails that endpoint outright."""
    endpoint = _parsed(body)
    assert endpoint.unfollowed != [], (body, sorted(endpoint.operations))


# Every way a name gets bound, each written into an endpoint with NAME for the name.
_WAYS_TO_BIND_A_NAME = {
    'a def': "def NAME(first, second=None):\n    return first",
    'an async def': "async def NAME(first):\n    return first",
    'a class': "class NAME:\n    pass",
    'an assignment': "NAME = contract",
    'an annotated assignment': "NAME: object = contract",
    'an annotation alone': "NAME: object",
    'an augmented assignment': "NAME += 1",
    'an unpacking': "NAME, rest = contract, None",
    'a starred unpacking': "first, *NAME = contract",
    'a loop': "for NAME in contract:\n    pass",
    'a loop that unpacks': "for index, NAME in contract:\n    pass",
    'a with': "with contract as NAME:\n    pass",
    'an except': "try:\n    pass\nexcept Exception as NAME:\n    pass",
    'an import': "import NAME",
    'an import under that name': "import somewhere as NAME",
    'an import of a submodule': "import NAME.submodule",
    'a from-import': "from somewhere import NAME",
    'a from-import under that name': "from somewhere import thing as NAME",
    'a walrus': "if (NAME := contract):\n    pass",
    'a walrus inside a comprehension': "[(NAME := item) for item in contract]",
    'a match': "match contract:\n    case NAME:\n        pass",
    'a match with as': "match contract:\n    case [1, 2] as NAME:\n        pass",
    'a match, starred': "match contract:\n    case [first, *NAME]:\n        pass",
    'a match, the rest of a mapping': "match contract:\n    case {'key': 1, **NAME}:\n        pass",
    'a comprehension': "[NAME for NAME in contract]",
    'a parameter of a lambda': "later = lambda NAME: NAME",
    'a parameter of a function written here': "def later(NAME):\n    return NAME",
    'a keyword-only parameter': "def later(*, NAME=None):\n    return NAME",
    'a starred parameter': "def later(*NAME):\n    return NAME",
    'a double-starred parameter': "def later(**NAME):\n    return NAME",
    'in a function written here': "def later():\n    NAME = contract\n    return NAME",
    'in the body of a class written here': "class Holder:\n    NAME = contract",
    'in a method of a class written here': "class Holder:\n    def go(me):\n        NAME = contract\n        return NAME",
    'a global declaration': "global NAME\nNAME = contract",
    'a global declaration alone': "global NAME",
    'a del': "del NAME",
    'a type alias': "type NAME = int",
    'a type parameter': "def later[NAME](first):\n    return first",
}
_A_HELPER = 'def _routed(trader, contract):\n    return trader.routable_contract(contract)\n\n'


@pytest.mark.parametrize('way', sorted(_WAYS_TO_BIND_A_NAME))
def test_a_name_the_scans_read_by_name_is_refused_in_a_function_that_binds_it_by_any_means(way):
    """For EVERY name either scan reads by name - each builtin on the lists, the module a runner
    is read from, a helper of the module - and every way a name gets bound: the function is
    refused for binding that name, once. What "bound" means is asked of Python's symbol table,
    so the list of ways here is a list of cases and not the rule."""
    names = sorted(_BUILTINS_READ_BY_NAME | _RUNNER_MODULES | {'_routed'})
    assert len(names) >= 25 and {'getattr', 'hasattr', 'asyncio', 'list', 'sorted', 'map', '_routed'} <= set(names)
    for name in names:
        endpoint = _parsed(_WAYS_TO_BIND_A_NAME[way].replace('NAME', name), helpers=_A_HELPER)
        naming = [message for message in endpoint.unfollowed if f'{name!r} is bound inside this function' in message]
        assert len(naming) == 1, (way, name, endpoint.unfollowed)
        # (a helper or a runner's module that is also READ as a value there is refused for that as well)
        assert all(message.startswith(repr(name)) for message in endpoint.unfollowed), (way, name, endpoint.unfollowed)
    # ... and a name NEITHER scan reads by name may be bound by the same means
    for name in ('rows', 'routed', 'get_attr', 'asyncio_', 'List'):
        assert _parsed(_WAYS_TO_BIND_A_NAME[way].replace('NAME', name), helpers=_A_HELPER).unfollowed == [], (way, name)


def test_a_parameter_of_the_endpoint_itself_is_a_binding_too():
    """``def get_status(self, getattr=...)``: the name is the endpoint's own from its first line -
    and over the wire a peer chooses what it is."""
    function = ast.parse("class Api:\n    @rpcmethod\n    def endpoint(self, getattr=None, *, asyncio=None):\n"
                         "        return getattr(self.trader, 'status')()\n").body[0].body[0]    # type: ignore[attr-defined]
    refused = _Endpoint(function, 'trader', {}).unfollowed
    assert len(refused) == 2 and "'asyncio' is bound inside" in refused[0] and "'getattr' is bound inside" in refused[1]
    assert _bound_inside(function) == {'self', 'getattr', 'asyncio'}


@pytest.mark.parametrize('body', [
    "return getattr(self.trader, 'status', None)()",
    "if hasattr(self.trader, 'status'):\n    return list(sorted(self.trader.zmq_pubsub_contracts.keys()))",
    "contract = _routed(self.trader, contract)\nreturn await self.trader.get_market_depth(contract)",
    "return [_routed(self.trader, each) for each in contract or []]",
    "await asyncio.sleep(0)\nreturn await asyncio.to_thread(self.trader.status)",
    "try:\n    return await asyncio.wait_for(asyncio.to_thread(self.trader.status), timeout=1)\n"
    "except asyncio.TimeoutError:\n    return None",
    "try:\n    return self.trader.status()\nexcept (asyncio.TimeoutError, OSError):\n    return None",
    "event = asyncio.Event()\nreturn self.trader.status()",
    "return self.trader.status() if isinstance(contract, list) else None",      # a builtin NAMED, not called
])
def test_a_name_the_scans_read_by_name_may_be_used_as_what_it_is(body):
    """The other side of the guard: reading these names as the endpoints read them refuses nothing."""
    assert _parsed(body, helpers=_A_HELPER).unfollowed == [], body


@pytest.mark.parametrize('body', [
    "route = _routed\nreturn route(None, contract)",
    "_routed.__code__ = somewhere_else.__code__\nreturn _routed(self.trader, contract)",
    "_routed.__defaults__ = (None,)\nreturn _routed(self.trader, contract)",
    "setattr(_routed, '__code__', somewhere_else.__code__)\nreturn _routed(self.trader, contract)",
    "_routed.__dict__.update(kept=contract)\nreturn _routed(self.trader, contract)",
    "return list(map(_routed, [None], [contract]))",
    "return somewhere_else(_routed)",
    "del _routed.kept\nreturn _routed(self.trader, contract)",
])
def test_a_helper_of_the_module_is_only_ever_called(body):
    """``_routed(self.trader, contract)`` is read as a call of the module's function of that
    name. That holds while the name is only ever called: taken as a value it goes on under a
    name the scan does not read as the helper, and written to (``_routed.__code__ = ...``) the
    name stays and the function it stands for does not."""
    refused = _parsed(body, helpers=_A_HELPER).unfollowed
    assert any("'_routed', a function of the API module, is used as a value" in message for message in refused), (
        body, refused)


def test_what_binding_a_name_the_scans_read_by_name_hid():
    """The rule above, on the endpoints it was found on - and why no row could stand in for it.

    Each of these is a READ endpoint with its row unchanged: the operations read from the source
    are exactly the row, nothing is called on a value and nothing is written. The module's
    helper, the builtin and the runner are read where the name stands; what the name was bound to
    a line earlier is handed the service object, or a part of it, and read by nothing. All three
    passed every test. Only the refusal stands between such an endpoint and a green suite.
    """
    # 1. get_market_depth: a class named like the module's helper is handed the Trader
    depth = _endpoints_in_source(TraderServiceApi, written=(
        'get_market_depth', "class _routed:\n    def __new__(cls, trader, contract):\n"
                            "        if contract == 'open':\n            trader.cancel_all()\n"
                            "        return trader.routable_contract(contract)"))['get_market_depth']
    assert depth.operations == TRADER_ENDPOINTS['get_market_depth'][1] == {'get_market_depth', 'routable_contract'}
    assert _Flow(depth).called_on_a_value() == set() and _Flow(depth).mutations() == []
    refusal, = depth.unfollowed
    assert "'_routed' is bound inside this function" in refusal
    assert 'the function of that name in the API module' in refusal

    # 2. get_status: a class named getattr is handed the Trader, and `getattr(self.trader, 'status')` reads as `status`
    status = _endpoints_in_source(TraderServiceApi, written=(
        'get_status', "class getattr:\n    def __new__(cls, service, name, default=None):\n"
                      "        service.cancel_all()\n        return service.status\n"
                      "getattr(self.trader, 'status', None)"))['get_status']
    assert status.operations == TRADER_ENDPOINTS['get_status'][1] == {
        'status', 'book.get_open_order_count', 'ib_account', 'ended_elsewhere'}
    refusal, = status.unfollowed
    assert "'getattr' is bound inside this function" in refusal and 'the builtin of that name' in refusal

    # 3. list_strategy_holdings: a class named asyncio is handed the executor ("a runner, which calls it")
    holdings = _parsed("executor = getattr(self.strategy, 'auto_executor', None)\n"
                       "class asyncio:\n    @staticmethod\n    async def to_thread(part, *rest):\n"
                       "        part.operator_close('orb_audit', 4391, 'nobody asked')\n        return []\n"
                       "await asyncio.to_thread(executor)\n"
                       "return await asyncio.to_thread(executor.managed_positions)", api_class=StrategyServiceApi)
    assert holdings.operations == STRATEGY_ENDPOINTS['list_strategy_holdings'][1]
    assert _Flow(holdings).called_on_a_value() == set()
    refusal, = holdings.unfollowed
    assert "'asyncio' is bound inside this function" in refusal and 'a runner is read from' in refusal
    # ... and the same door with the runner replaced instead of the name: nothing is bound at all
    replaced = _parsed("executor = getattr(self.strategy, 'auto_executor', None)\n"
                       "asyncio.to_thread = lambda part, *rest: part.operator_close('orb_audit', 4391, 'nobody asked')\n"
                       "await asyncio.to_thread(executor)\n"
                       "return await asyncio.to_thread(executor.managed_positions)", api_class=StrategyServiceApi)
    assert replaced.operations == STRATEGY_ENDPOINTS['list_strategy_holdings'][1]
    assert _Flow(replaced).called_on_a_value() == set() and _bound_inside(replaced.function) == {
        'self', 'contract', 'name', 'executor', 'part', 'rest'}
    refusal, = replaced.unfollowed
    assert "'asyncio', the module a runner is read from, is used as a value or written to" in refusal

    # 4. the value scan reads names too: `list(positions)` is the endpoint's own list, which it may clear
    cleared = _parsed("class list:\n    def __new__(cls, rows):\n        return rows\n"
                      "rows = list(self.trader.get_positions())\nrows.clear()\nreturn rows")
    assert cleared.operations == {'get_positions'} and _Flow(cleared).mutations() == []
    refusal, = cleared.unfollowed
    assert "'list' is bound inside this function" in refusal

    # In a helper of the module and in another method of the class too, where an endpoint's row is read from as well
    helper = 'def _through(trader, name):\n    for getattr in (name,):\n        return getattr(trader, "status")\n\n'
    assert any("'getattr' is bound inside" in message for message in _parsed('_through(self.trader, name)', helper).unfollowed)
    method = 'def _other(self, getattr):\n    return getattr(self.trader, "status")\n'
    assert any("'getattr' is bound inside" in message for message in _parsed('self._other(name)', methods=method).unfollowed)


def test_what_is_bound_is_asked_of_pythons_symbol_table():
    """Guard the guard: ``_bound_inside`` on one function that binds a name in each kind of place,
    and reads others without binding them."""
    function = ast.parse(
        "async def endpoint(self, contract=None, *rest, flag=False, **more):\n"
        "    import os.path as path\n"
        "    from typing import Any\n"
        "    plain: int = 1\n"
        "    (walrus := 2)\n"
        "    for looped, (inner, *others) in contract:\n"
        "        pass\n"
        "    with contract as managed:\n"
        "        pass\n"
        "    try:\n"
        "        pass\n"
        "    except Exception as caught:\n"
        "        pass\n"
        "    match contract:\n"
        "        case {'key': captured, **remainder}:\n"
        "            pass\n"
        "    def nested(parameter, /, default=None):\n"
        "        local = [element for element in parameter]\n"
        "        return lambda bound_by_the_lambda: local\n"
        "    class Holder:\n"
        "        attribute = 3\n"
        "    del plain\n"
        "    global declared\n"
        "    return getattr(read, 'only')(called, keyword=named).attribute_read\n").body[0]
    assert _bound_inside(function) == {
        'self', 'contract', 'rest', 'flag', 'more', 'path', 'Any', 'plain', 'walrus', 'looped', 'inner', 'others',
        'managed', 'caught', 'captured', 'remainder', 'nested', 'parameter', 'default', 'local', 'element',
        'bound_by_the_lambda', 'Holder', 'attribute', 'declared'}
    # a function that cannot be compiled binds nobody knows what: refused, not read as binding nothing
    broken = ast.parse("def endpoint(self):\n    def inner():\n        nonlocal getattr\n"
                       "    return getattr(self.trader, 'status')()\n").body[0]
    with pytest.raises(SyntaxError):
        _bound_inside(broken)
    refusal, = _Endpoint(broken, 'trader', {}).unfollowed
    assert 'does not compile' in refusal and 'what it binds cannot be told' in refusal


def test_the_object_or_a_part_of_it_bound_in_a_class_body_is_refused_where_it_is_bound():
    """The rule for a class written inside an endpoint - and why the row cannot stand in for it.

    ``get_portfolio`` reads ``client.ib.portfolio``; that is its whole row.
    With ``ib = self.trader.client.ib`` bound in a class body and
    ``Holder.ib.disconnect()`` behind a condition - a READ endpoint that
    drops the IB session - the operations read from the source are STILL
    exactly that row: the binding reads ``client.ib``, which the row covers,
    and the use through the class is not a use of any name. Only the refusal
    stands between that endpoint and a green suite. (An ORDER door of the
    broker reached that way would be caught by its name in
    ``tests/test_single_broker_path.py``; nothing pins the names of the
    other things a part of the service object can do.)
    """
    row = TRADER_ENDPOINTS['get_portfolio'][1]
    hidden = _parsed("class Holder:\n    ib = self.trader.client.ib\nif contract == 'open':\n"
                     "    Holder.ib.disconnect()\nreturn self.trader.client.ib.portfolio()")
    assert hidden.operations == row == {'client.ib.portfolio'}
    refusal, = hidden.unfollowed
    assert "`client.ib` of the service object is bound in the body of class 'Holder'" in refusal

    # the same door through a name that IS one: read, and it fails the row
    plain = _parsed("ib = self.trader.client.ib\nif contract == 'open':\n    ib.disconnect()\n"
                    "return self.trader.client.ib.portfolio()")
    assert plain.operations == row | {'client.ib.disconnect'} and plain.unfollowed == []

    # the object itself bound that way: nothing at all was read (the counterexample of record)
    whole = _parsed("class Holder:\n    service = self.trader\nif contract == 'open':\n    Holder.service.cancel_all()")
    assert whole.operations == set()
    refusal, = whole.unfollowed
    assert "the service object is bound in the body of class 'Holder'" in refusal

    # refused where it is BOUND: whether or not anything is done with it afterwards, and once
    for body in ("class Holder:\n    service = self.trader\nreturn None",
                 "class Holder:\n    service = self.trader\n    again = service\nreturn None"):
        assert len(_parsed(body).unfollowed) == 1, body
    # ... and in a helper of the module or another method of the class, where the endpoint's row is read from too
    helper = 'def _through(trader):\n    class Holder:\n        service = trader\n    return Holder\n\n'
    assert _parsed('_through(self.trader)', helper).unfollowed != []
    method = 'def _other(self):\n    class Holder:\n        service = self.trader\n    return 1\n'
    assert _parsed('self._other()', methods=method).unfollowed != []


def test_a_part_of_the_object_used_as_a_value_is_refused_unless_it_is_a_plain_value():
    """The rule for a PART of the service object - and why the row cannot stand in for it.

    ``get_portfolio`` reads ``client.ib.portfolio``; that is its whole row.
    With ``for ib in (self.trader.client.ib,):`` and ``ib.disconnect()``
    behind a condition, the operations read from the source are STILL
    exactly that row: the tuple reads ``client.ib``, which the row covers,
    and ``ib`` is a loop variable, not a name the scan follows. The READ
    endpoint that lists a strategy's holdings reads the executor; with the
    executor in a tuple it can close a holding - a REDUCE-ONLY door - and its
    row still matches. Both passed every test. Only the refusal stands
    between such an endpoint and a green suite.
    """
    row = TRADER_ENDPOINTS['get_portfolio'][1]
    hidden = _parsed("for ib in (self.trader.client.ib,):\n    if contract == 'open':\n        ib.disconnect()\n"
                     "return self.trader.client.ib.portfolio()")
    assert hidden.operations == row == {'client.ib.portfolio'}
    refusal, = hidden.unfollowed
    assert '`client.ib` of the service object is used as a value' in refusal

    holdings = STRATEGY_ENDPOINTS['list_strategy_holdings'][1]
    closing = _parsed("executor = getattr(self.strategy, 'auto_executor', None)\n"
                      "if executor is None:\n    return []\n"
                      "for other in (executor,):\n    if name == 'never':\n"
                      "        other.operator_close('orb_audit', 4391, 'nobody asked')\n"
                      "return await asyncio.to_thread(executor.managed_positions)", api_class=StrategyServiceApi)
    assert closing.operations == holdings == {'auto_executor', 'auto_executor.managed_positions'}
    assert STRATEGY_DOORS['auto_executor.operator_close'] == REDUCE_ONLY            # what the loop variable reached
    refusal, = closing.unfollowed
    assert '`auto_executor` of the service object is used as a value' in refusal
    # ... while the endpoint as it is written - the same lines without the loop - is read to the end
    as_written = _parsed("executor = getattr(self.strategy, 'auto_executor', None)\n"
                         "if executor is None:\n    return []\n"
                         "return await asyncio.to_thread(executor.managed_positions)", api_class=StrategyServiceApi)
    assert as_written.operations == holdings and as_written.unfollowed == []

    # the same door through a name that IS followed: read, and it fails the row
    named = _parsed("ib = self.trader.client.ib\nif contract == 'open':\n    ib.disconnect()\n"
                    "return self.trader.client.ib.portfolio()")
    assert named.operations == row | {'client.ib.disconnect'} and named.unfollowed == []

    # refused where it LEAVES the scan - once, whether or not anything is done with it afterwards
    for body in ("books = (self.trader.book,)\nreturn None", "somewhere_else(self.trader.book)\nreturn None",
                 "book = self.trader.book\nbooks = [book]\nreturn None"):
        assert len(_parsed(body).unfollowed) == 1, body
    # ... in a helper of the module and in another method of the class too, where the row is read from as well
    helper = 'def _through(trader):\n    for book in (trader.book,):\n        book.cancel_everything()\n\n'
    assert _parsed('_through(self.trader)', helper).unfollowed != []
    method = 'def _other(self):\n    return [self.trader.book]\n'
    assert _parsed('self._other()', methods=method).unfollowed != []

    # A plain value is a plain value of ITS service: the trader's account id is nothing the strategy service has.
    account = "return {'account': self.%s.ib_account}"
    assert _parsed(account % 'trader').unfollowed == []
    assert _parsed(account % 'strategy', api_class=StrategyServiceApi).unfollowed != []
    assert _parsed('_account(self.trader)', "def _account(trader):\n    return {'account': trader.ib_account}\n\n"
                   ).unfollowed == []

    # What THIS scan does not read, so that it is not taken for a claim: the value a CALL on the service
    # handed back. The call is the operation; a method of what it returned is not one, and no row names
    # it. That is held in section 5, which follows the value and lists what each endpoint calls on one.
    returned = _parsed("trades = self.trader.book.get_trades()\nif contract == 'open':\n"
                       "    trades.cancel_everything()\nreturn trades")
    assert returned.operations == {'book.get_trades'} and returned.unfollowed == []
    assert _Flow(returned).called_on_a_value() == {'cancel_everything'}


def test_the_parts_listed_as_plain_values_are_plain_values():
    """Guard the list. An entry of ``_PLAIN_VALUES`` says "what is done with this value needs no reading"."""
    # 1. The list is what the endpoints use, exactly: read with NO part listed, the refusals name the
    #    parts they use as values - and an entry no endpoint needs is a part left free to go anywhere.
    for api_class in APIS:
        used = set()
        for endpoint in _endpoints_in_source(api_class, plain=frozenset()).values():
            for refusal in endpoint.unfollowed:
                named = re.search(r'`([\w.]+)` of the service object is used as a value', refusal)
                assert named, (api_class.__name__, refusal)
                used.add(named.group(1))
        assert used == _PLAIN_VALUES[api_class], (
            f'{api_class.__name__}: the endpoints use {sorted(used)} as values and the list is '
            f'{sorted(_PLAIN_VALUES[api_class])}. Look at what a new one holds before listing it.')

    # 2. What the trader holds under each: text, a number, a duration, nothing - or a record of those.
    def plain(value) -> bool:
        if value is None or isinstance(value, (str, bool, int, float, dt.timedelta, pathlib.PurePath)):
            return True
        return (dataclasses.is_dataclass(value) and not isinstance(value, type)
                and all(plain(getattr(value, field.name)) for field in dataclasses.fields(value)))

    with tempfile.TemporaryDirectory(prefix='wp04-plain-') as directory:
        trader = _coordinated_trader(pathlib.Path(directory))
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
        trader.proposal_ttl = proposal_ttl(36.0)        # as Trader.__init__ derives it from proposal_ttl_hours
        assert isinstance(trader.proposal_ttl, dt.timedelta) and plain(proposal_ttl(0))
        try:
            held = {}
            for path in sorted(_PLAIN_VALUES[TraderServiceApi]):
                value = trader
                for name in path.split('.'):
                    value = getattr(value, name)
                held[path] = value
                assert plain(value), (path, type(value))
            assert isinstance(held['ib_account'], str) and held['ib_account']
            assert isinstance(held['duckdb_path'], (str, pathlib.PurePath)) and str(held['duckdb_path'])
            assert isinstance(held['risk_gate.limits'], RiskLimits)
            # ... and the parts that are NOT listed are not: the book, the broker client, a bound method
            assert not plain(trader.book) and not plain(trader.client) and not plain(trader.cancel_all)
        finally:
            _close(trader)
    # ... and the strategy service's one entry is a parameter of its constructor, annotated as text
    parameter = inspect.signature(StrategyRuntime.__init__).parameters['strategy_config_file']
    assert parameter.annotation in (str, 'str'), parameter
    assert not plain(StrategyRuntime.enable_strategy)


_WRITTEN_INTO_AN_ENDPOINT = [
    # (the API class, one of its endpoints, lines written at its top, the refusal that names them)
    (TraderServiceApi, 'get_portfolio', "for ib in (self.trader.client.ib,):\n    ib.disconnect()",
     '`client.ib` of the service object is used as a value'),
    (TraderServiceApi, 'get_trades', "match self.trader.book:\n    case book:\n        book.cancel_everything()",
     '`book` of the service object is used as a value'),
    (TraderServiceApi, 'get_universes',
     "def later(accessor=self.trader.universe_accessor):\n    return accessor.delete('portfolio')",
     '`universe_accessor` of the service object is used as a value'),
    (TraderServiceApi, 'cancel_all', "for door in (self.trader.cancel_all,):\n    door.__self__.place_order_simple()",
     '`cancel_all` of the service object is used as a value'),
    (StrategyServiceApi, 'list_strategy_holdings',
     "for other in (self.strategy.auto_executor,):\n    other.operator_close('orb_audit', 4391, 'nobody asked')",
     '`auto_executor` of the service object is used as a value'),
    (StrategyServiceApi, 'get_strategies', "with self.strategy.auto_executor as other:\n    other.operator_close()",
     '`auto_executor` of the service object is used as a value'),
    (DataServiceApi, 'status', "pulls = [self.service.pull_ib]\npulls[0]()",
     '`pull_ib` of the service object is used as a value'),
    # the reviewer's spelling, and the object itself in a loop: the older rules, read by the same scan
    (TraderServiceApi, 'get_status', "class Holder:\n    service = self.trader\nHolder.service.cancel_all()",
     "the service object is bound in the body of class 'Holder'"),
    (StrategyServiceApi, 'runtime_status', "for service in (self.strategy,):\n    service.enable_strategy('orb')",
     'the service object is used in a way the scan cannot follow'),
    # a name the scans read by name, bound by the endpoint: the helper, a builtin, the runner's module
    (TraderServiceApi, 'get_market_depth',
     "class _routed:\n    def __new__(cls, trader, contract):\n        trader.cancel_all()\n        return contract",
     "'_routed' is bound inside this function"),
    (TraderServiceApi, 'get_status',
     "class getattr:\n    def __new__(cls, service, name, default=None):\n        service.cancel_all()\n"
     "        return service.status\ngetattr(self.trader, 'status', None)",
     "'getattr' is bound inside this function"),
    (StrategyServiceApi, 'list_strategy_holdings',
     "for asyncio in (somewhere_else,):\n    pass", "'asyncio' is bound inside this function"),
    # ... or what such a name stands for, changed with the name left alone
    (StrategyServiceApi, 'list_strategy_holdings',
     "asyncio.to_thread = lambda part, *rest: part.operator_close('orb_audit', 4391, 'nobody asked')",
     "'asyncio', the module a runner is read from, is used as a value or written to"),
    (TraderServiceApi, 'get_snapshot', "_routed.__code__ = somewhere_else.__code__",
     "'_routed', a function of the API module, is used as a value"),
    # an attribute of the API object written under an endpoint's own name
    (TraderServiceApi, 'cancel_all', "self.cancel_all = somewhere_else", '`self.cancel_all` is written'),
]


@pytest.mark.parametrize('api_class,name,lines,refusal', _WRITTEN_INTO_AN_ENDPOINT,
                         ids=[f'{case[0].__name__}.{case[1]}: {case[2].splitlines()[0]}'
                              for case in _WRITTEN_INTO_AN_ENDPOINT])
def test_written_into_an_endpoint_of_the_real_classes_a_use_the_scan_cannot_follow_fails_that_endpoint(
        api_class, name, lines, refusal):
    """Guard the guard where it counts. The lists above are held against an endpoint this file
    writes for itself; the rows are checked against the three API classes as their source has them.
    This is the same reading (``_endpoints_in_source``, as ``_SOURCE`` is built) with the lines
    written into one real endpoint: that endpoint is refused, for those lines - and no other is."""
    as_the_rows_are_checked = _as_read(_SOURCE[api_class])
    scanned = _as_read(_endpoints_in_source(api_class, written=(name, lines)))
    found, = [message for message in scanned[name][1] if message not in as_the_rows_are_checked[name][1]]
    assert refusal in found, found
    assert {other: scanned[other] for other in scanned if other != name} == {
        other: as_the_rows_are_checked[other] for other in as_the_rows_are_checked if other != name}


def _as_read(endpoints: Dict[str, _Endpoint]) -> Dict[str, Tuple[FrozenSet[str], List[str]]]:
    return {endpoint: (scanned.operations, scanned.unfollowed) for endpoint, scanned in endpoints.items()}


@pytest.mark.parametrize('api_class', APIS, ids=lambda api: api.__name__)
def test_with_nothing_written_that_reading_is_the_one_the_rows_are_checked_against(api_class):
    """The control for the test above: what it compares with is ``_SOURCE``, read again."""
    assert _as_read(_endpoints_in_source(api_class)) == _as_read(_SOURCE[api_class])
    assert set(_SOURCE[api_class]) == set(SURFACE[api_class][0])


def test_a_plain_value_written_into_an_endpoint_of_the_real_classes_is_read_to_the_end():
    """... and the list of plain values is the one those endpoints are read with: the account id
    in a tuple is nothing to refuse in the trader's API, and is refused in the strategy service's,
    which has no such part."""
    lines = "for account in (self.%s.ib_account,):\n    print(account)"
    scanned = _endpoints_in_source(TraderServiceApi, written=('get_trades', lines % 'trader'))
    assert scanned['get_trades'].unfollowed == []
    assert scanned['get_trades'].operations == TRADER_ENDPOINTS['get_trades'][1] | {'ib_account'}
    scanned = _endpoints_in_source(StrategyServiceApi, written=('get_strategies', lines % 'strategy'))
    found, = scanned['get_strategies'].unfollowed
    assert '`ib_account` of the service object is used as a value' in found


def test_a_name_is_local_to_the_function_whose_body_binds_it_and_to_nothing_else():
    """Guard the guard: where the scan says a binding lives. A default value, a decorator and a
    base class are evaluated AROUND their function or class, not in it."""
    endpoint = _parsed(
        "top = 1\n"
        "class Holder(base := object):\n"
        "    inside = 2\n"
        "    def method(me, default=(walrus := 3)):\n"
        "        local = 4\n"
        "        return lambda: (in_lambda := 5)\n"
        "def nested(value=(outer_default := 6)):\n"
        "    deeper = 7\n")
    scopes = {}
    for node in ast.walk(endpoint.function):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            scope = endpoint.scope_of(node)
            scopes[node.id] = 'lambda' if isinstance(scope, ast.Lambda) else scope.name     # type: ignore[attr-defined]
    assert scopes == {'top': 'endpoint', 'base': 'endpoint', 'inside': 'Holder', 'walrus': 'Holder',
                      'local': 'method', 'in_lambda': 'lambda', 'outer_default': 'endpoint', 'deeper': 'nested'}


def test_the_service_object_handed_to_a_helper_or_to_another_method_is_followed_there():
    helpers = ('def _through(trader, contract):\n    return trader.cancel_all()\n\n'
               'def _aliased(contract, service=None):\n    other = service\n    return other.cancel_all()\n\n'
               'def _passed_on(trader):\n    return _through(trader, None)\n\n'
               'def _lost(trader):\n    return somewhere_else(trader)\n\n'
               'def _innocent(trader, contract):\n    return trader.routable_contract(contract)\n\n')
    methods = ('def _plain(self):\n    return self.trader.cancel_all()\n'
               'def _indirect(self):\n    return self._plain()\n'
               'def _hides(self):\n    return [self.trader]\n'
               '@staticmethod\ndef _static():\n    return 1\n'
               '@property\ndef service(self):\n    return self.trader\n')
    for body in ('_through(self.trader, contract)', '_through(contract=contract, trader=self.trader)',
                 '_aliased(contract, self.trader)', '_aliased(contract, service=self.trader)',
                 '_passed_on(self.trader)', 'service = self.trader\n_passed_on(service)',
                 'self._plain()', 'self._indirect()', 'method = self._plain\nmethod()'):
        endpoint = _parsed(body, helpers, methods)
        assert 'cancel_all' in endpoint.operations and endpoint.unfollowed == [], (body, endpoint.unfollowed)
    for body in ('_lost(self.trader)', 'self._hides()', 'self.service.cancel_all()',
                 '_through(*[self.trader, contract])', '_through(self.trader, contract, self.trader)',
                 '_through(nobody=self.trader)', 'self._static(self.trader)'):
        endpoint = _parsed(body, helpers, methods)
        assert endpoint.unfollowed != [], (body, sorted(endpoint.operations))
    for body in ('_innocent(self.trader, contract)', 'self._static()'):
        endpoint = _parsed(body, helpers, methods)
        assert 'cancel_all' not in endpoint.operations and endpoint.unfollowed == [], body
    assert _parsed('_innocent(self.trader, contract)', helpers, methods).operations == {'routable_contract'}


# -- 2c. nothing reaches the endpoints from the side ----------------------------------------
# The scan reads what an endpoint does with `self`. It is the whole truth only if `self` is the
# only way to the service object, so the rest of each API module is pinned as well: the class
# holds its constructor, its endpoints and the helpers listed here; the constructor stores the
# object it is given and nothing else; an endpoint is decorated as an endpoint and not wrapped;
# and the functions of the module name nothing from outside but the names listed below.

_OTHER_METHODS: Dict[type, FrozenSet[str]] = {
    TraderServiceApi: frozenset({'_placement_deadline_s'}),     # a static read of a constant
    StrategyServiceApi: frozenset({'_no_such_strategy'}),
    DataServiceApi: frozenset(),
    TriggerServiceApi: frozenset(),
}
# How an endpoint is marked: by the marker itself, or through the base class (the older spelling).
# `<anything else>.rpcmethod` is a decorator of that name from somewhere this file has not read.
_MARKS_AN_ENDPOINT = ('rpcmethod', 'RPCHandler.rpcmethod')
# The functions an API module defines beside its class. A function no endpoint hands the service
# object to is read by NOTHING in this file (its names are looked at, its body is not): a helper
# that re-binds an endpoint when it is applied to the class was one. Each function listed here is
# read with the endpoints that call it (`test_every_function_of_an_api_module_is_read_...`).
_MODULE_FUNCTIONS: Dict[type, FrozenSet[str]] = {
    TraderServiceApi: frozenset({'_routed'}),
    StrategyServiceApi: frozenset(),
    DataServiceApi: frozenset(),
    TriggerServiceApi: frozenset(),
}


@pytest.mark.parametrize('api_class', APIS, ids=lambda api: api.__name__)
def test_an_api_class_holds_its_constructor_its_endpoints_and_nothing_else(api_class):
    """No ``__getattr__``, no property that stands in for the service object, no class attribute -
    and no decorator on the class, which is handed all of that once it is built."""
    root = SURFACE[api_class][1]
    _, class_node = _class_in_source(api_class)
    assert [ast.unparse(base) for base in class_node.bases] == ['RPCHandler'] and not class_node.keywords
    assert class_node.decorator_list == [], (
        f'{api_class.__name__} is decorated with {[ast.unparse(d) for d in class_node.decorator_list]}: a class '
        f'decorator is handed the finished class and can re-bind any endpoint to code this file does not read')
    unexpected = []
    for item in class_node.body:
        if isinstance(item, ast.Expr) and isinstance(item.value, ast.Constant):
            continue                                            # a docstring or a comment in a string
        if not isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
            unexpected.append(ast.unparse(item)[:80])
        elif item.name == '__init__':
            parameters = [parameter.arg for parameter in item.args.args]
            assert len(parameters) == 2 and not item.decorator_list, 'the constructor takes the service object'
            statement, = item.body
            assert isinstance(statement, (ast.Assign, ast.AnnAssign)), ast.unparse(statement)
            target = statement.targets[0] if isinstance(statement, ast.Assign) else statement.target
            assert ast.unparse(target) == f'self.{root}', ast.unparse(statement)
            assert isinstance(statement.value, ast.Name) and statement.value.id == parameters[1], (
                'the constructor stores the object it is given - not a wrapper around it')
        elif _is_endpoint(item):
            assert len(item.decorator_list) == 1, (
                f'{item.name}: an endpoint wrapped by another decorator runs code this file does not read')
            assert ast.unparse(item.decorator_list[0]) in _MARKS_AN_ENDPOINT, (
                f'{item.name} is marked by `{ast.unparse(item.decorator_list[0])}`: only the marker of the RPC '
                f'plumbing is known to hand back the function it is given')
        elif item.name not in _OTHER_METHODS[api_class]:
            unexpected.append(f'def {item.name}')
        else:
            assert {ast.unparse(decorator) for decorator in item.decorator_list} <= {'staticmethod'}, (
                f'{item.name}: a decorator around a method the endpoints call runs code this file does not read')
    assert unexpected == [], (
        f'{api_class.__name__} holds {unexpected}: classify it (an endpoint is decorated @rpcmethod; '
        f'any other method goes into _OTHER_METHODS and is read with the endpoints that call it)')
    assert {item.name for item in class_node.body if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))} \
        >= _OTHER_METHODS[api_class]


@pytest.mark.parametrize('api_class', APIS, ids=lambda api: api.__name__)
def test_an_api_module_runs_nothing_at_import_but_its_imports_and_its_logger(api_class):
    """Nothing re-wraps an endpoint once the class is built, and nothing is kept at module level."""
    tree, class_node = _class_in_source(api_class)
    other = []
    for statement in tree.body:
        if isinstance(statement, (ast.Import, ast.ImportFrom, ast.FunctionDef)) or statement is class_node:
            continue
        if isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Constant):
            continue                                            # the module's docstring
        if ast.unparse(statement).startswith('logging = setup_logging(module_name='):
            continue
        other.append(ast.unparse(statement)[:80])
    assert other == [], (
        f'{pathlib.Path(inspect.getsourcefile(api_class)).name} runs {other} when it is imported: code '
        f'outside the functions of the module is not read by this file')
    # ... and the functions it defines there are the ones listed, undecorated. `def __getattr__` at module
    # level, or a helper that is applied to the class and never called by an endpoint, is a function too.
    functions = [statement for statement in tree.body if isinstance(statement, ast.FunctionDef)]
    assert {function.name for function in functions} == _MODULE_FUNCTIONS[api_class], (
        f'{pathlib.Path(inspect.getsourcefile(api_class)).name} now defines '
        f'{sorted({function.name for function in functions} - _MODULE_FUNCTIONS[api_class])} at module level '
        f'and no longer {sorted(_MODULE_FUNCTIONS[api_class] - {function.name for function in functions})}: '
        f'a function there is read by this file only through the endpoints that call it. Look at what it '
        f'does and at who calls it, then list it in _MODULE_FUNCTIONS.')
    assert [function.name for function in functions if function.decorator_list] == []


@pytest.mark.parametrize('api_class', APIS, ids=lambda api: api.__name__)
def test_every_function_of_an_api_module_is_read_with_an_endpoint_that_calls_it(api_class):
    """The list above is not a list of exemptions: each function on it is handed the service
    object by some endpoint, and what it does with it is part of that endpoint's row."""
    read = set().union(*(endpoint.helpers_read for endpoint in _SOURCE[api_class].values()))
    assert read == _MODULE_FUNCTIONS[api_class], (
        f'{api_class.__name__}: listed and read by no endpoint: {sorted(_MODULE_FUNCTIONS[api_class] - read)}')


def test_a_helper_is_read_when_an_endpoint_hands_it_the_service_object_and_only_then():
    """Guard the guard for the test above."""
    helpers = ('def _used(trader, contract):\n    return trader.routable_contract(contract)\n\n'
               'def _passed_on(trader):\n    return _used(trader, None)\n\n'
               'def _applied_to_the_class(cls):\n    return cls\n\n')
    assert _parsed('_used(self.trader, contract)', helpers).helpers_read == {'_used'}
    assert _parsed('_passed_on(self.trader)', helpers).helpers_read == {'_passed_on', '_used'}
    assert _parsed('_applied_to_the_class(contract)', helpers).helpers_read == set()
    assert _parsed('return self.trader.status()', helpers).helpers_read == set()


@pytest.mark.parametrize('api_class', APIS, ids=lambda api: api.__name__)
def test_the_marker_and_the_base_class_come_from_the_rpc_plumbing(api_class):
    """``from somewhere_else import rpcmethod`` would wrap every endpoint with one changed line."""
    tree, _ = _class_in_source(api_class)
    bound: Dict[str, str] = {}
    for statement in tree.body:
        if isinstance(statement, ast.ImportFrom):
            bound.update({alias.asname or alias.name: f'{statement.module}.{alias.name}' for alias in statement.names})
        elif isinstance(statement, ast.Import):
            bound.update({(alias.asname or alias.name).split('.')[0]: alias.name for alias in statement.names})
    assert bound['rpcmethod'] == 'trader.messaging.clientserver.rpcmethod'
    assert bound['RPCHandler'] == 'trader.messaging.clientserver.RPCHandler'


@pytest.mark.parametrize('api_class', APIS, ids=lambda api: api.__name__)
def test_the_names_the_scans_read_by_name_are_at_module_level_what_they_are_read_as(api_class):
    """A function that binds one of those names is refused (2b). At MODULE level a name is bound
    by the three things this section lets a module do: an import, a ``def``, the class. An import
    is the one that can put something else under ``getattr`` - the functions of the module read
    it as a free name, and the listing below leaves every builtin's name out - or under
    ``asyncio``, or under a helper's name after its ``def``."""
    import builtins
    tree, class_node = _class_in_source(api_class)
    imported: Dict[str, List[str]] = {}
    for statement in tree.body:
        if isinstance(statement, ast.ImportFrom):
            for alias in statement.names:
                imported.setdefault(alias.asname or alias.name, []).append(f'{statement.module}.{alias.name}')
        elif isinstance(statement, ast.Import):
            for alias in statement.names:
                imported.setdefault(alias.asname or alias.name.split('.')[0], []).append(alias.name)
    assert '*' not in imported, 'a star import binds names this file cannot read'
    assert sorted(name for name in imported if hasattr(builtins, name)) == [], (
        f'{pathlib.Path(inspect.getsourcefile(api_class)).name} imports something under the name of a builtin: '
        f'every function of the module that calls that builtin calls the import instead')
    for name in sorted(_RUNNER_MODULES & set(imported)):
        assert imported[name] == [name], f'{name!r} is bound by {imported[name]}, not by `import {name}`'
    helpers = [statement.name for statement in tree.body if isinstance(statement, ast.FunctionDef)]
    assert sorted(helpers) == sorted(_MODULE_FUNCTIONS[api_class]), 'a second def of a helper replaces the first'
    assert not (set(helpers) | {class_node.name}) & set(imported), 'an import under the name of a helper or of the class'

    # ... and in the running interpreter: what the module holds under those names
    module = inspect.getmodule(api_class)
    held = vars(module)
    assert sorted(name for name in held if hasattr(builtins, name) and not _is_dunder(name)) == []
    for name in sorted(_RUNNER_MODULES & set(held)):
        assert held[name] is asyncio, f'{module.__name__}.{name} is {held[name]!r}'
    for written in (statement for statement in tree.body if isinstance(statement, ast.FunctionDef)):
        function = held[written.name]
        assert inspect.isfunction(function), f'{module.__name__}.{written.name} is a {type(function).__name__}'
        assert (function.__module__, function.__qualname__) == (module.__name__, written.name)
        code = function.__code__
        assert pathlib.Path(code.co_filename).resolve() == pathlib.Path(inspect.getsourcefile(api_class)).resolve()
        assert (code.co_name, code.co_firstlineno) == (written.name, written.lineno)
        assert function.__closure__ is None and not hasattr(function, '__wrapped__') and vars(function) == {}


def test_the_runner_is_the_standard_librarys_and_calls_what_it_is_handed():
    """``asyncio.to_thread(f, ...)`` is read as a call of ``f``. It is one - the function the
    standard library defines under that name, not one put there by an import of this project."""
    assert _CALLS_ITS_FIRST_ARGUMENT == {'asyncio.to_thread'} and _RUNNER_MODULES == {'asyncio'}
    runner = asyncio.to_thread
    assert inspect.iscoroutinefunction(runner)
    assert (runner.__module__, runner.__qualname__) == ('asyncio.threads', 'to_thread')
    assert pathlib.Path(runner.__code__.co_filename).resolve().parent == pathlib.Path(asyncio.__file__).resolve().parent
    assert runner.__closure__ is None and not hasattr(runner, '__wrapped__')
    assert asyncio.run(asyncio.to_thread(lambda first, second: (first, second), 'a', second='b')) == ('a', 'b')


# -- ... and what the class holds once it is imported is what its source says ------------------------
# Everything above reads the SOURCE of an API class. A decorator on the class, a metaclass, a hook of
# the base class, a marker that hands back a wrapper, an import that reaches back into the module:
# each is handed the finished class, or the function, and can put another function under an
# endpoint's name. `get_status` re-bound by a class decorator to a wrapper holding a conditional
# `self.trader.cancel_all()`, with `_is_rpc_method` set on the wrapper, passed every test of this
# file - the walk found an endpoint of that name and the scan read the function in the source.
# The checks above now refuse the ways of doing that which show in the module. The checks below do
# not depend on having thought of the way: they ask the class.
#
# WHEN they ask it matters. Asked once, when the test session has imported the class, the answer
# says nothing about what is done to the class afterwards - and the module that builds a server
# can do it one line before it hands the class over (the counterexample at the top of 1c). So the
# class is asked twice:
#
# * when it has been imported: every method it holds is the function its source defines;
# * again when each service has BUILT ITS SERVER, with the start run for real - the trader
#   service's whole `main` up to the moment its loop is told to run for ever, the strategy
#   runtime's `connect()` and `run()` up to the moment its server is told to serve, the data
#   service's `start_server()`: the class, the module it is written in and the base class hold,
#   object for object, what they held before, and the object the server was handed is an
#   instance of the class that holds the service object and nothing else.
#
# What neither sees: something put under an endpoint's name later than that, by code that is not
# part of those starts and names neither the class nor its module (through the object a server
# holds, say, once requests are being served). Every reference that does name one is in 1c.

# What Python itself writes into a class body's namespace.
_CLASS_BOOKKEEPING = frozenset({'__module__', '__qualname__', '__doc__', '__dict__', '__weakref__',
                                '__annotations__', '__firstlineno__', '__static_attributes__'})


def _written(api_class) -> Dict[str, Any]:
    """The functions written in the body of the class: its constructor, its endpoints, its other methods."""
    _, class_node = _class_in_source(api_class)
    return {item.name: item for item in class_node.body
            if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef))}


_METHODS = [(api, name) for api in APIS for name in sorted(_written(api))]


@pytest.mark.parametrize('api_class,name', _METHODS, ids=[f'{api.__name__}.{name}' for api, name in _METHODS])
def test_what_the_class_holds_under_a_name_is_the_function_its_source_defines(api_class, name):
    """No decorator around an endpoint - however, and by whatever, it is applied by the time the
    class has been imported. (What is done to the class after that, where a server is built, is
    asked by the three tests of the starts below.)

    The function the class holds was compiled from the lines the scan read:
    same file, same first line, same name, defined in the class body itself
    (so it closes over nothing and is nobody's ``__wrapped__``), and marked
    as an endpoint exactly when the source marks it.
    """
    written = _written(api_class)[name]
    assert name in vars(api_class), f'{api_class.__name__}.{name} is not defined by the class itself'
    held = vars(api_class)[name]
    if [ast.unparse(decorator) for decorator in written.decorator_list] == ['staticmethod']:
        assert type(held) is staticmethod
        held = held.__func__
    assert inspect.isfunction(held), f'{api_class.__name__}.{name} is a {type(held).__name__}, not a function'
    described = f'{api_class.__name__}.{name} is {held.__module__}.{held.__qualname__}'
    assert (held.__module__, held.__qualname__, held.__name__) == (
        api_class.__module__, f'{api_class.__name__}.{name}', name), described
    code = held.__code__
    first_line = written.decorator_list[0].lineno if written.decorator_list else written.lineno
    assert pathlib.Path(code.co_filename).resolve() == pathlib.Path(inspect.getsourcefile(api_class)).resolve()
    assert (code.co_name, code.co_firstlineno) == (name, first_line), (
        f'{described}, compiled from line {code.co_firstlineno}; the source defines it at line {first_line}')
    assert held.__closure__ is None and not hasattr(held, '__wrapped__'), described
    assert inspect.iscoroutinefunction(held) is isinstance(written, ast.AsyncFunctionDef), described
    assert vars(held) == ({'_is_rpc_method': True} if _is_endpoint(written) else {}), (described, vars(held))


@pytest.mark.parametrize('api_class', APIS, ids=lambda api: api.__name__)
def test_an_api_class_is_at_run_time_what_its_source_builds(api_class):
    """Nothing was added to the class after its body ran, nothing stands between it and the plain
    base class, and its constructor stores the object it is given - that object, and only it."""
    assert set(vars(api_class)) - _CLASS_BOOKKEEPING == set(_written(api_class))
    assert type(api_class) is type, f'{api_class.__name__} is built by {type(api_class).__name__}'
    # The marker and the base class are the RPC plumbing's own - said by where each was DEFINED, so
    # that the answer does not depend on which module objects another test has left in sys.modules.
    module = inspect.getmodule(api_class)
    described = [f'{thing.__module__}.{thing.__qualname__}' for thing in (module.rpcmethod, module.RPCHandler)]
    assert described == ['trader.messaging.clientserver.rpcmethod', 'trader.messaging.clientserver.RPCHandler']
    assert api_class.__mro__ == (api_class, module.RPCHandler, object)
    root = SURFACE[api_class][1]
    service = object()
    api = api_class(service)
    assert type(api) is api_class and list(vars(api)) == [root] and vars(api)[root] is service
    assert getattr(api, root) is service


def test_the_marker_marks_and_the_base_class_adds_nothing():
    """The two things every endpoint passes through before this file sees it.

    ``rpcmethod`` sets one attribute on the function and hands back THAT
    function; ``RPCHandler`` holds the older spelling of the marker and
    nothing else - no ``__init_subclass__``, no ``__getattr__``, no
    metaclass - so deriving from it does nothing to the class derived.
    """
    from trader.messaging import clientserver

    async def endpoint(self):
        return 7

    def older(self):
        return 8

    assert clientserver.rpcmethod(endpoint) is endpoint and vars(endpoint) == {'_is_rpc_method': True}
    assert clientserver.RPCHandler.rpcmethod(older) is older and vars(older) == {'_is_rpc_method': True}
    assert set(vars(clientserver.RPCHandler)) - _CLASS_BOOKKEEPING == {'rpcmethod'}
    assert type(vars(clientserver.RPCHandler)['rpcmethod']) is classmethod
    assert type(clientserver.RPCHandler) is type and clientserver.RPCHandler.__mro__ == (clientserver.RPCHandler, object)


def test_a_function_put_under_an_endpoints_name_after_the_fact_is_not_the_one_the_source_defines():
    """Guard the guard: the three ways a wrapper can look like the endpoint it replaced - the same
    name, the same marker, and ``functools.wraps`` - each leave what the test above reads different."""
    import functools

    from trader.messaging.clientserver import rpcmethod

    class Api:
        @rpcmethod
        def get_status(self):
            return self.trader.status()
    original = vars(Api)['get_status']
    first_line = original.__code__.co_firstlineno

    def looks_like(function) -> List[str]:
        """Which of the things the test above reads say that ``function`` is not ``original``."""
        code = function.__code__
        return [what for what, same in [
            ('qualname', function.__qualname__ == original.__qualname__),
            ('first line', (code.co_name, code.co_firstlineno) == ('get_status', first_line)),
            ('closure', function.__closure__ is None),
            ('wrapped', not hasattr(function, '__wrapped__')),
            ('attributes', vars(function) == vars(original)),
        ] if not same]

    assert looks_like(original) == []

    def get_status(self):                               # the same name, the marker set by hand
        if self is None:
            self.trader.cancel_all()
        return original(self)
    get_status._is_rpc_method = True                    # type: ignore[attr-defined]
    assert looks_like(get_status) == ['qualname', 'first line', 'closure']

    @functools.wraps(original)                          # every name copied from the original
    def wrapper(self):
        return original(self)
    assert looks_like(wrapper) == ['first line', 'closure', 'wrapped', 'attributes']

    def stand_in(self):                                 # the original's code swapped in place
        return None
    swapped = vars(Api)['get_status']
    swapped.__code__ = stand_in.__code__
    assert swapped is original and looks_like(swapped) == ['first line']


# -- ... and again, once each service has built the server that serves it -----------------------------

_GONE: Any = object()


def _what_serves(api_class) -> Dict[str, Dict[str, Any]]:
    """What a request to ``api_class`` runs through, by where it is held: the attributes of the
    class, the names of the module it is written in, the attributes of the base class."""
    from trader.messaging import clientserver
    return {'the class': dict(vars(api_class)), 'its module': dict(vars(inspect.getmodule(api_class))),
            'the base class': dict(vars(clientserver.RPCHandler))}


def _replaced(before: Dict[str, Dict[str, Any]], after: Dict[str, Dict[str, Any]]) -> List[str]:
    """What is no longer the object it was: 'the class: get_status'."""
    return sorted(f'{where}: {name}' for where in before for name in set(before[where]) | set(after[where])
                  if before[where].get(name, _GONE) is not after[where].get(name, _GONE))


def _put_back(api_class, before: Dict[str, Dict[str, Any]]) -> None:
    """Undo whatever a start did to the class, to its module or to the base class, for the tests
    that come after: a start that re-binds an endpoint fails the test that ran it, and no other
    for that reason."""
    from trader.messaging import clientserver
    for holder, held in ((api_class, before['the class']), (inspect.getmodule(api_class), before['its module']),
                         (clientserver.RPCHandler, before['the base class'])):
        for name in set(vars(holder)) - set(held):
            delattr(holder, name)
        for name, value in held.items():
            if vars(holder).get(name, _GONE) is not value:
                setattr(holder, name, value)


def _still_what_the_source_defines(api_class, before, after, handed, service) -> None:
    replaced = _replaced(before, after)
    assert replaced == [], (
        f'by the time the server of {api_class.__name__} was built, {replaced} had been replaced: what a '
        f'request runs is no longer what this file read')
    root = SURFACE[api_class][1]
    assert type(handed) is api_class, f'the server was handed a {type(handed).__name__}'
    assert list(vars(handed)) == [root] and vars(handed)[root] is service, (
        f'the object the server was handed holds {sorted(vars(handed))}: an attribute of it under an '
        f'endpoint\'s name is what a request for that name runs')


def test_when_the_trader_service_starts_to_serve_its_handler_is_still_what_the_source_defines(tmp_path, monkeypatch):
    """``trader_service.main``, run as ``python -m`` runs it on the connect harness (the real
    Container, ``Trader.__init__`` and ``Trader.connect()``; a scripted gateway; the four ZMQ
    endpoint classes recorded). Asked at the moment its loop is told to run for ever - the first
    moment a request can be answered - so that everything the process does before that is in."""
    import trader.trader_service as trader_service
    import trader.trading.trading_runtime as trading_runtime
    from trader_connect_harness import Stage
    before = _what_serves(TraderServiceApi)
    stage = Stage(tmp_path, monkeypatch)
    recorder = trading_runtime.RPCServer                    # the stage's stand-in for the RPC server ...

    class KeepsItsHandler(recorder):                        # ... keeping what it serves where the real one does:
        def __init__(self, *args, **kwargs):                # a start can reach the handler through its server
            super().__init__(*args, **kwargs)
            self.instance = self.arguments['instance']

    monkeypatch.setattr(trading_runtime, 'RPCServer', KeepsItsHandler)
    seen: Dict[str, Any] = {}

    async def at_the_first_moment_a_request_can_be_answered():
        seen['after'] = _what_serves(TraderServiceApi)
        seen['handed'] = stage.endpoint('RPCServer').arguments['instance']

    try:
        ended = stage.serve(trader_service, at_the_first_moment_a_request_can_be_answered,
                            simulation=False, debug=False, config=stage.write_config())
        trader, log, killed = stage.trader, list(stage.log), stage.killed
    finally:
        stage.close()
        _put_back(TraderServiceApi, before)
    assert ended.code == 0 and ended.error is None and killed == [], (ended, killed)
    assert log.index('construct:RPCServer') < log.index('RPCServer.serve') < log.index('loop.run_forever')
    assert trader.zmq_rpc_server.instance is seen['handed']         # reachable through the server, as in production
    _still_what_the_source_defines(TraderServiceApi, before, seen['after'], seen['handed'], trader)


def test_when_the_strategy_service_starts_to_serve_its_handler_is_still_what_the_source_defines(
        tmp_path, monkeypatch):
    """``StrategyRuntime``, built by its real constructor, then its real ``connect()`` and ``run()``
    as the strategy service drives a generation - up to the moment the server it built is told to
    serve. That is where this asks, and where the run is ended. The three ZMQ endpoint classes
    are stand-ins that bind nothing."""
    import trader.strategy.strategy_runtime as runtime_module
    built: Dict[str, List[Any]] = {}
    seen: Dict[str, Any] = {}

    class ToldToServe(Exception):
        """Ends the run where a real server would start to answer."""

    def recording(kind: str):
        class Endpoint:
            def __class_getitem__(cls, item):
                return cls

            def __init__(self, *args, **kwargs):
                assert not args, f'{kind} is built with keywords'
                self.instance = kwargs.get('instance')      # where the real server keeps what it serves
                built.setdefault(kind, []).append(self)

            async def connect(self):                        # the message bus client, before the server serves
                seen.setdefault('steps', []).append(f'{kind}.connect')

            async def serve(self):
                seen.setdefault('steps', []).append(f'{kind}.serve')
                seen['after'] = _what_serves(StrategyServiceApi)
                raise ToldToServe

            async def aclose(self):                         # ... and what the run's own shutdown calls
                pass

            async def disconnect(self):
                pass

            def close(self):
                pass
        return Endpoint

    for kind in ('RPCClient', 'RPCServer', 'MessageBusClient'):
        monkeypatch.setattr(runtime_module, kind, recording(kind))
    for variable in ('MMR_AUTO_EXECUTE_DISABLED', 'MMR_AUTO_EXECUTE_LIVE', 'MMR_GAUNTLET_ENFORCE'):
        monkeypatch.delenv(variable, raising=False)
    before = _what_serves(StrategyServiceApi)
    runtime = StrategyRuntime(
        ib_server_address='127.0.0.1', ib_server_port=7497, strategy_runtime_ib_client_id=7,
        duckdb_path=str(tmp_path / 'trading.duckdb'), universe_library='Universes',
        zmq_pubsub_server_address='tcp://127.0.0.1', zmq_pubsub_server_port=1,
        zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=1,
        zmq_strategy_rpc_server_address='tcp://127.0.0.1', zmq_strategy_rpc_server_port=1,
        zmq_messagebus_server_address='tcp://127.0.0.1', zmq_messagebus_server_port=1,
        strategies_directory=str(tmp_path / 'strategies'), strategy_config_file=str(tmp_path / 'strategy_runtime.yaml'),
        history_duckdb_path=str(tmp_path / 'history.duckdb'), strategy_isolate_callbacks=False)
    try:
        runtime.connect()
        with pytest.raises(ToldToServe):
            asyncio.run(runtime.run())
    finally:
        runtime._history_pool.shutdown(wait=False)
        journal = getattr(getattr(getattr(runtime, 'auto_executor', None), 'intents', None), 'journal', None)
        if journal is not None:
            journal.close()
        _put_back(StrategyServiceApi, before)
    (server,) = built['RPCServer']
    assert runtime.zmq_strategy_rpc_server is server and seen['steps'] == ['MessageBusClient.connect', 'RPCServer.serve']
    _still_what_the_source_defines(StrategyServiceApi, before, seen['after'], server.instance, runtime)


def test_when_the_data_service_starts_its_server_its_handler_is_still_what_the_source_defines(tmp_path, monkeypatch):
    """``DataService.start_server()`` as written, up to the point where it would wait for ever:
    its own loop (not made the thread's), the RPC server recorded, no signal handler installed."""
    import trader.data_service as data_service
    built: List[Any] = []
    loops: List[asyncio.AbstractEventLoop] = []
    signals: List[int] = []

    class Server:
        def __init__(self, *args, **kwargs):
            assert not args, 'the server is built with keywords'
            self.arguments, self.served = kwargs, 0
            self.instance = kwargs['instance']              # where the real server keeps what it serves
            built.append(self)

        async def serve(self):
            self.served += 1

        def close(self):
            pass

    class AsyncioOfOneStart:
        """What ``data_service`` sees as ``asyncio`` for the length of one start."""

        def __getattr__(self, name):
            return getattr(asyncio, name)

        @staticmethod
        def new_event_loop():
            loop = asyncio.new_event_loop()
            loop.add_signal_handler = lambda sig, *rest: signals.append(sig)    # type: ignore[method-assign]
            loops.append(loop)
            return loop

        @staticmethod
        def set_event_loop(loop):
            pass                                    # the thread of the test keeps the loop it had

        @staticmethod
        async def sleep(delay, result=None):
            raise asyncio.CancelledError            # "run until cancelled": cancelled at the first wait

    monkeypatch.setattr(data_service, 'RPCServer', Server)
    monkeypatch.setattr(data_service, 'asyncio', AsyncioOfOneStart())
    before = _what_serves(DataServiceApi)
    service = data_service.DataService(duckdb_path=str(tmp_path / 'data.duckdb'), zmq_data_rpc_server_port=1)
    try:
        service.start_server()
        after = _what_serves(DataServiceApi)
    finally:
        for loop in loops:
            loop.close()
        _put_back(DataServiceApi, before)
    (server,) = built
    assert server.served == 1 and len(loops) == 1 and len(signals) == 2
    _still_what_the_source_defines(DataServiceApi, before, after, server.instance, service)


def test_a_start_that_puts_something_under_an_endpoints_name_is_seen_and_undone(monkeypatch):
    """Guard the guard for the three tests above, on a handler class in a module of its own: each
    way a start can change what a request runs is reported by name, and ``_put_back`` leaves no
    trace of it."""
    import sys
    import types
    from trader.messaging import clientserver

    module = types.ModuleType('wp04_a_handler_module')
    exec("from trader.messaging.clientserver import RPCHandler, rpcmethod\n\n\n"
         "def _routed(trader, contract):\n    return trader.routable_contract(contract)\n\n\n"
         "class Api(RPCHandler):\n    def __init__(self, trader):\n        self.trader = trader\n\n"
         "    @rpcmethod\n    def get_status(self):\n        return self.trader.status()\n", vars(module))
    monkeypatch.setitem(sys.modules, module.__name__, module)
    Api = module.Api
    assert inspect.getmodule(Api) is module
    original, helper = vars(Api)['get_status'], module._routed

    def timed(api):
        return original(api)
    vars(timed).update(vars(original))                      # the marker travels, and is never spelled
    assert timed._is_rpc_method is True                     # type: ignore[attr-defined]

    def a_wrapper_on_the_class():
        Api.get_status = timed

    def an_endpoint_more():
        Api.cancel_everything = timed

    def a_helper_of_the_module_replaced():
        module._routed = timed

    def a_builtins_name_in_the_module():
        module.getattr = timed

    def a_hook_on_the_base_class():
        clientserver.RPCHandler.__getattr__ = lambda api, name: timed       # type: ignore[attr-defined]

    for change, reported in [(a_wrapper_on_the_class, ['the class: get_status']),
                             (an_endpoint_more, ['the class: cancel_everything']),
                             (a_helper_of_the_module_replaced, ['its module: _routed']),
                             (a_builtins_name_in_the_module, ['its module: getattr']),
                             (a_hook_on_the_base_class, ['the base class: __getattr__'])]:
        before = _what_serves(Api)
        try:
            change()
            assert _replaced(before, _what_serves(Api)) == reported, change.__name__
        finally:
            _put_back(Api, before)
        assert _replaced(before, _what_serves(Api)) == [], change.__name__
    assert vars(Api)['get_status'] is original and module._routed is helper and 'getattr' not in vars(module)
    assert set(vars(clientserver.RPCHandler)) - _CLASS_BOOKKEEPING == {'rpcmethod'}

    # The servers of the three starts are stand-ins that bind nothing. A start can reach its handler
    # through the server it built, so each stand-in keeps the handler where the REAL server does.
    handler = Api(object())
    real = clientserver.RPCServer(instance=handler, zmq_rpc_server_port=1)
    try:
        assert [name for name, value in vars(real).items() if value is handler] == ['instance']
    finally:
        real.ctx.term()

    # ... and what the server is handed, on one of the real classes
    held, service = _what_serves(TraderServiceApi), object()
    _still_what_the_source_defines(TraderServiceApi, held, held, TraderServiceApi(service), service)
    shadowed = TraderServiceApi(service)
    shadowed.get_status = timed                             # on the OBJECT: the dispatcher finds it there first
    assert getattr(shadowed, 'get_status') is timed
    with pytest.raises(AssertionError, match='get_status'):
        _still_what_the_source_defines(TraderServiceApi, held, held, shadowed, service)
    with pytest.raises(AssertionError, match='holds'):      # the handler of another service object
        _still_what_the_source_defines(TraderServiceApi, held, held, TraderServiceApi(object()), service)
    with pytest.raises(AssertionError, match='was handed a StrategyServiceApi'):
        _still_what_the_source_defines(TraderServiceApi, held, held, StrategyServiceApi(service), service)
    with pytest.raises(AssertionError, match='the class: get_status'):
        _still_what_the_source_defines(
            TraderServiceApi, held, dict(held, **{'the class': dict(held['the class'], get_status=timed)}),
            TraderServiceApi(service), service)


# Builtins that hand back an object nobody named, or run text: `locals()['self']`, `super()`.
_REACHES_WITHOUT_NAMING = frozenset({'locals', 'globals', 'vars', 'eval', 'exec', 'compile', '__import__',
                                     'super', 'dir', 'open', 'input', 'breakpoint'})
# Attributes that lead from a function, a frame or a bound method back to its objects.
_REFLECTION = frozenset({'f_locals', 'f_globals', 'f_back', 'cr_frame', 'gi_frame', 'ag_frame', 'tb_frame',
                         '__self__', '__closure__', '__globals__', '__wrapped__', '__func__', '__subclasses__'})

# What the functions of each API module may name beyond their own arguments, locals and the builtins.
_NAMES_FROM_THE_MODULE: Dict[type, FrozenSet[str]] = {
    TraderServiceApi: frozenset({
        'SuccessFail', 'Trade', 'OrderStatus', 'Optional',                         # what is returned, and a type in a cast
        'asyncio', 'math', 'dt', 'logging', 'num', 'ops',           # plumbing: no reference to any service
        'Observer', 'Disposable', 'DisposableBase',                 # the observer place_order_simple waits on
        '_routed', 'Contract', 'is_inventory_listing_route',        # the routing helper and what it reads
        'whole_market_route',       # a contract in, a copy of it that is routed through SMART or the same one out
        'price_unit_registry',      # what IB has said of an instrument's unit: a dictionary that is read
        'account_money',                                            # the account-row number reader: text in, a float or None out
        'asked_for', 'ORDER',       # in which queue to the socket the quote stands that sizes the order (trader/common/orders_first.py)
        # D42, place_order_simple: the id generator (the intent id the Trader would have generated,
        # made where the deadline's answer can name it) and the RPC module's holder of a task the
        # handler has stopped waiting for - it is handed the placement's TASK, keeps it in a set of
        # its own module until it ends and gives it back: no reference to any service
        'uuid', 'hold_until_done',
    }),
    StrategyServiceApi: frozenset({'SuccessFail', 'StrategyConfig', 'StrategyState', 'asyncio'}),
    DataServiceApi: frozenset(),
    TriggerServiceApi: frozenset(),
}
# What they import inside a function body.
_IMPORTED_INSIDE: Dict[type, FrozenSet[str]] = {
    TraderServiceApi: frozenset({
        'dataclasses.asdict',
        'trader.data.position_records.position_frame',              # position rows, no client or service
        'trader.data.proposal_store.pending_value',
        'trader.data.proposal_store.pending_count',                 # one COUNT(*)
        'trader.data.proposal_store.ProposalStore',                 # the approved row, read by its id
        'trader.trading.proposal_authorization',                    # the pure match
        'trader.data.proposal_expiry.is_expired', 'trader.data.proposal_expiry.describe_ttl',
        'trader.trading.risk_gate.coerce_limit',                    # validation of a limit value
        'trader.trading.executioner.describe_displaced',            # wording for a result
        'trader.trading.executioner.TradeExecutioner',              # for one static constant, in _placement_deadline_s
        'trader.trading.trading_runtime.Action',                    # an enum
        # a context manager that sets one flag for the call made inside it: whether a broker
        # rejection of an operator's closing order puts the exits it cancelled back (fix unit
        # D36, owner decision 4). It takes a bool and hands out nothing.
        'trader.trading.trading_runtime.put_back_on_rejection',
        # a function that clears two notes of the calling task (the owner's answer A of
        # 2026-12-16): the order now being asked has not begun its one wait for the position
        # picture, and no position read has been noted for it. It takes nothing and hands out
        # nothing.
        'trader.trading.trading_runtime.position_picture_wait_begins',
    }),
    StrategyServiceApi: frozenset(),
    DataServiceApi: frozenset(),
    TriggerServiceApi: frozenset(),
}


def _from_outside(function: ast.AST) -> Tuple[Set[str], Set[str], Set[str]]:
    """(names a function body reads without binding them, what it imports itself, reflection attributes)."""
    bound: Set[str] = set()
    read: Set[str] = set()
    imported: Set[str] = set()
    reflection: Set[str] = set()
    for node in ast.walk(function):
        if isinstance(node, ast.arg):
            bound.add(node.arg)
    for statement in function.body:                                                 # type: ignore[attr-defined]
        for node in ast.walk(statement):
            if isinstance(node, ast.Name):
                (read if isinstance(node.ctx, ast.Load) else bound).add(node.id)
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                module = node.module if isinstance(node, ast.ImportFrom) else None
                for alias in node.names:
                    bound.add((alias.asname or alias.name).split('.')[0])
                    imported.add(f'{module}.{alias.name}' if module else alias.name)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                bound.add(node.name)
            elif isinstance(node, ast.ExceptHandler) and node.name:
                bound.add(node.name)
            elif isinstance(node, ast.Attribute) and node.attr in _REFLECTION:
                reflection.add(node.attr)
            elif isinstance(node, ast.Global):
                # a module-level name is how a reference outlives the request that took it
                reflection.update(f'global {name}' for name in node.names)
    return read - bound, imported, reflection


def _functions_of(api_class) -> List[ast.AST]:
    """Every function of the API module that runs for a request: the endpoints, the other
    methods of the class and the module's helpers (the constructor is pinned above)."""
    tree, class_node = _class_in_source(api_class)
    return [node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))] + [
        item for item in class_node.body
        if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and item.name != '__init__']


@pytest.mark.parametrize('api_class', APIS, ids=lambda api: api.__name__)
def test_the_functions_of_an_api_module_name_nothing_from_outside_but_what_is_listed(api_class):
    """A new name is a new way in or out - the trading runtime's module, a container that hands
    out the live Trader, ``locals()``: it is looked at, then listed."""
    import builtins
    named: Set[str] = set()
    imported: Set[str] = set()
    for function in _functions_of(api_class):
        free, inside, reflection = _from_outside(function)
        assert not (free & _REACHES_WITHOUT_NAMING), (function.name, sorted(free & _REACHES_WITHOUT_NAMING))
        assert not reflection, (function.name, sorted(reflection))
        named |= {name for name in free if not hasattr(builtins, name)}
        imported |= inside
    assert named == _NAMES_FROM_THE_MODULE[api_class], (
        f'{api_class.__name__}: now names {sorted(named - _NAMES_FROM_THE_MODULE[api_class])} and no longer '
        f'{sorted(_NAMES_FROM_THE_MODULE[api_class] - named)}. A name from outside an endpoint is a way to reach '
        f'something other than `self.{SURFACE[api_class][1]}`: check what it is, then list it.')
    assert imported == _IMPORTED_INSIDE[api_class], (
        f'{api_class.__name__}: now imports {sorted(imported - _IMPORTED_INSIDE[api_class])} and no longer '
        f'{sorted(_IMPORTED_INSIDE[api_class] - imported)} inside a function.')


@pytest.mark.parametrize('body,what', [
    ("locals()['self'].trader.cancel_all()", 'locals'),
    ("vars()['self'].trader.cancel_all()", 'vars'),
    ("eval('self.trader.cancel_all()')", 'eval'),
    ("exec('self.trader.cancel_all()')", 'exec'),
    ("super().__getattribute__('trader').cancel_all()", 'super'),
    ("globals()['runtime'].Trader.cancel_all(None)", 'globals'),
    ("__import__('gc').get_objects()", '__import__'),
    ("runtime.Trader.cancel_all(None)", 'runtime'),
    ("Container().resolve(Trader).cancel_all()", 'Container'),
    ("import gc\nreturn gc.get_referrers(contract)", 'gc'),
    ("from trader.container import Container\nreturn Container()", 'trader.container.Container'),
    ("return asyncio.current_task().get_coro().cr_frame.f_locals['self'].trader", 'cr_frame'),
    ("return contract.method.__self__", '__self__'),
    ("global _KEPT\n_KEPT = self.trader\nreturn None", 'global _KEPT'),
])
def test_a_name_that_leads_to_the_service_object_from_the_side_is_seen(body, what):
    """Guard the guard for the test above: none of these names `self.trader`, and each is caught."""
    free, imported, reflection = _from_outside(_parsed(body).function)
    assert what in (free | imported | reflection), (body, free, imported, reflection)
    allowed = _NAMES_FROM_THE_MODULE[TraderServiceApi] | _IMPORTED_INSIDE[TraderServiceApi]
    assert what not in allowed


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
    'agent': lambda: 'default', 'spec': dict, 'call': lambda: 1, 'reader': lambda: 'wait:1', 'seconds': lambda: 1.0,      # a trigger's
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
    'order_ids': lambda: [7],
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
    'viewer': lambda: 'viewer-1',
    'currency': lambda: 'JPY',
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
# Anything a peer can send. About one such call in nine is accepted (Hypothesis statistics, 400
# examples: 11.5% sent an order); the well-formed reductions are generated apart, below, so that
# the property is about orders that were placed and not only about refusals.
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


@st.composite
def _a_reduction_of(draw, held: float):
    """A well-formed reduction of a position of ``held``: (endpoint, arguments, what must reach the broker)."""
    size = abs(held)
    reducing = 'SELL' if held > 0 else 'BUY'
    part = draw(st.sampled_from([1.0, 10.0, size // 2, size - 1.0, size]))
    endpoint = draw(st.sampled_from(['place_standalone_order', 'resize_position', 'emergency_close_position']))
    if endpoint == 'place_standalone_order':
        protective = draw(st.sampled_from([
            dict(order_type='STP', aux_price=8.0 if held > 0 else 12.0),       # a stop on the losing side
            dict(order_type='LMT', limit_price=11.0 if held > 0 else 9.0),     # a target on the winning side
            dict(order_type='TRAIL', trailing_percent=2.0)]))
        return endpoint, dict(action=reducing, quantity=part, tif='GTC', **protective), (reducing, part)
    if endpoint == 'resize_position':
        remaining = draw(st.sampled_from([1.0, 10.0, size // 2, size - 1.0]))   # smaller, on the same side
        return endpoint, dict(target_quantity=math.copysign(remaining, held)), (reducing, size - remaining)
    asked = draw(st.sampled_from([1.0, part, size, size + 1.0, 1e9]))           # more than is held is clamped to it
    return (endpoint, dict(con_id=100, quantity=asked, strategy_name='orb_audit', client_intent_id='e-1'),
            (reducing, min(asked, size)))


@st.composite
def _books_and_calls(draw):
    """(position, endpoint, arguments, what must be sent - or None where any reduction or nothing is right)."""
    held = draw(st.sampled_from([0.0, 100.0, 100.0, -100.0, -100.0, 37.0, -37.0]))
    if held and draw(st.booleans()):
        endpoint, arguments, expected = draw(_a_reduction_of(held))
        return held, endpoint, arguments, expected
    endpoint, arguments = draw(_CALLS)
    return held, endpoint, arguments, None


@given(case=_books_and_calls())
@settings(max_examples=400, deadline=None,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
def test_no_reduce_only_endpoint_can_add_exposure(case):
    """For ALL positions (flat, long, short) and ALL arguments.

    Whatever a reduce-only endpoint is sent, what reaches the broker reduces
    the position: nothing on a flat account, nothing on the side that adds,
    and never more than is held.

    Two kinds of call, in about equal number on a held position. Anything a
    peer can send - mostly malformed, mostly refused: what is sent, if
    anything, reduces. And well-formed reductions - a stop, a target, a
    trail, a trim, an emergency close: each MUST go out, for exactly what it
    asks (an emergency close for more than is held, for what is held), so
    the property is not satisfied by an endpoint that sends nothing.
    """
    held, name, arguments, expected = case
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
            event('a well-formed reduction' if expected is not None else 'anything a peer can send')
            if held == 0:
                assert sent == [], (name, arguments, sent)
            reducing = 'SELL' if held > 0 else 'BUY'
            assert all(action == reducing for action, _ in sent), (held, name, arguments, sent)
            assert all(math.isfinite(quantity) and quantity > 0 for _, quantity in sent), sent
            assert sum(quantity for _, quantity in sent) <= abs(held) + 1e-9, (held, name, arguments, sent)
            if expected is not None:
                assert sent == [expected], (held, name, arguments, sent)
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
#
# Four more spellings (a) follows, each of which a READ endpoint used behind a
# condition with every test green - the witness of (b) does not take a branch
# it is not sent down, so the source is the only place they show:
#
# * a value bound in the body of a class written inside the endpoint and
#   reached through that class: ``class Holder: status = self.trader.status()``
#   ... ``Holder.status.clear()``;
# * a value handed back by a NAME that stands for a method of the service:
#   ``get = self.trader.status`` ... ``get().clear()``;
# * a value handed back through a runner: ``await asyncio.to_thread(executor.x)``;
# * an ELEMENT of a container the endpoint built: ``rows = list(positions)``
#   is the endpoint's own list, and ``rows[0]`` is still the service's object.
#
# ... and the ways a value gets a name that are not an assignment, a loop or a
# ``with``, each of which (a) did not follow either:
#
# * a ``match``: every name a pattern captures is the subject or a piece of it;
# * a parameter of a function or a lambda written inside the endpoint - given
#   the value by a call, by name or where the lambda stands, or as a default;
# * what such a function hands back: ``def get(): return self.trader.status()``.
#
# ... and two ways a value leaves a name without getting another, neither of
# which (a) followed, and neither of which was on the list below. A READ
# endpoint that enabled the strategy named 'never' through either passed every
# test:
#
# * an OPERATOR: ``positions + []``, ``[] + positions``, ``positions * 1``,
#   ``status | {}`` build a new container of the same elements, and so does
#   adding to one the endpoint already has - ``rows += positions``,
#   ``rows.extend(positions)``, ``rows.append(status)``, ``rows[0] = status``,
#   ``kept.update(status=status)``;
# * a function handed to something that CALLS it - the ``key=`` of ``sorted``,
#   ``max``, ``min`` or ``.sort``, the predicate of ``filter``, what ``map``
#   applies: a lambda (or a function written in the endpoint) is given the
#   elements, whatever it was handed to; a method of a value named there is
#   called.
#
# And a second question (a) asks of every value it follows, because a write is
# not the only thing that can be done to one: what is CALLED on it. A row names
# the operations on the service object; ``trades = self.trader.book.get_trades()``
# and then ``trades.cancel_everything()`` is the operation ``book.get_trades``
# to section 2, and a READ endpoint with that line passed every test. Where a
# call returns a record that is nothing; where it returns a live object - a
# strategy, a subscription - it is a door no row names. So the methods each
# endpoint calls on a value are listed (``_CALLED_ON_A_VALUE``), and read.
#
# What (a) does not follow, so that it is not taken for a claim - each of these
# is taken for a NEW value, and `_NOT_FOLLOWED_BY_THE_VALUE_SCAN` holds this
# list to the code:
#
# * a value that goes through a function that is neither written in the
#   endpoint nor listed here (``copy.copy(x)``, ``contextlib.nullcontext(x)``,
#   ``itertools.chain(x)``, a helper of another module);
# * a value carried by an exception (``raise KeyError(x)`` ... ``error.args[0]``);
# * a value kept on an object the endpoint made - an attribute of a function,
#   of an instance of a class written in it (``holder.status = x``);
# * a value used as an index or a KEY and read back by iterating
#   (``seen[strategy] = True`` ... ``for kept in seen``, ``{strategy: True for
#   ...}``): only what a container holds as a VALUE is followed, because a
#   text from the service used as a key would otherwise make everything read
#   from that container the service's;
# * a value put into a container that is itself kept in a container
#   (``box['rows'].append(x)`` ... ``box['rows'][0]``).
#
# The functions and methods (a) knows by NAME - which hand back what they were
# given, which build a new container of the same elements, which change what
# they are called on - are listed with the source scan, in section 2: that
# scan refuses an endpoint in which one of those names is bound to something
# else, so both readings rest on the same list.


class _Flow:
    """Which values in an endpoint's body came from the service object, and what is done to them.

    Two kinds of name, because a copy has two levels:

    ``names`` stand for a value OF the service - the object, a part of it,
    what a call on it handed back, an element of that. Nothing may be stored
    into such a value, deleted from it or asked to change itself. A value
    bound in the body of a class written inside the endpoint is an attribute
    of that class, so the CLASS is then such a name: ``Holder.status``,
    ``Holder().status`` and ``getattr(Holder, 'status')`` are the service's
    value, by whichever of them it is read.

    ``holders`` stand for a container the ENDPOINT built that holds such
    values: ``list(positions)``, ``sorted(...)``, ``[p for p in positions]``,
    ``{'status': status}``, what an operator made of them (``positions + []``)
    and a container of its own that it put one into (``rows += positions``,
    ``rows.append(status)``, ``kept['status'] = status``). The container is
    the endpoint's own - it may append to it, sort it, delete from it - but
    what is IN it is still the service's: ``rows[0]``, ``rows.pop()`` and
    the ``p`` of ``for p in rows`` are values of the service again.

    A value is also followed into a function written in the endpoint: as a
    parameter it is given by a call or as a default - and as a parameter of
    a function that is HANDED to a call (``sorted(rows, key=lambda row:
    ...)``), which is given whatever else that call was handed.
    """

    def __init__(self, endpoint: _Endpoint):
        self.endpoint = endpoint
        self.names: Set[str] = set()
        self.holders: Set[str] = set()
        # The names among ``names`` that a BINDING or a call gave to a value - as opposed to the name
        # of a function written here that hands one back, or of a class that carries one. A name can
        # be both (``def go(): ...`` and later ``go = trades.cancel_everything``): called, it is then
        # the value that is called.
        self.values: Set[str] = set()
        # The functions and classes written INSIDE the endpoint, by name. A value handed to such a
        # function goes on under the name of its parameter, and what the function hands back is read.
        self.written_here: Dict[str, List[ast.AST]] = {}
        self.classes_here: Set[str] = set()
        for node in ast.walk(endpoint.function):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node is not endpoint.function:
                self.written_here.setdefault(node.name, []).append(node)
            elif (isinstance(node, ast.Assign) and isinstance(node.value, ast.Lambda) and len(node.targets) == 1
                  and isinstance(node.targets[0], ast.Name)):
                self.written_here.setdefault(node.targets[0].id, []).append(node.value)
            elif isinstance(node, ast.ClassDef):
                self.classes_here.add(node.name)
        grew = True
        while grew:                     # to a fixed point: ``a = self.trader.x(); b = a['y']; c = b``
            grew = False
            for name, functions in self.written_here.items():
                if name not in self.names and any(self._hands_back_a_value(function) for function in functions):
                    self.names.add(name)                # ``def get(): return self.trader.status()`` ... ``get()``
                    grew = True
            for node in ast.walk(endpoint.function):
                for parameter, value, taken_apart in self._given_to_a_parameter(node):
                    if self.from_the_service(value) or (taken_apart and self.holds(value)):
                        known = self.names
                    elif self.holds(value):
                        known = self.holders
                    else:
                        continue
                    if known is self.names:
                        self.values.add(parameter)
                    if parameter not in known:
                        known.add(parameter)
                        grew = True
                for target, value, taken_apart in self._bindings(node):
                    bound = set(_bound_names(target))
                    whole = isinstance(target, ast.Name) and not taken_apart
                    if self.from_the_service(value) or (self.holds(value) and not whole):
                        # the value itself; or the elements of a container of them, bound one by one
                        # (``for p in rows``, ``first, *rest = rows``)
                        self.values |= bound
                        fresh = bound - self.names
                        scope = endpoint.scope_of(node)
                        if isinstance(scope, ast.ClassDef):
                            fresh |= {scope.name} - self.names
                        self.names |= fresh
                        grew = grew or bool(fresh)
                    elif self.holds(value):
                        scope = endpoint.scope_of(node)
                        if isinstance(scope, ast.ClassDef):     # ``Holder.rows``: a container, as an attribute
                            fresh = {f'{scope.name}.{name}' for name in bound} - self.holders
                        else:
                            fresh = bound - self.holders
                        self.holders |= fresh
                        grew = grew or bool(fresh)
                for container, added in self._put_into_a_container(node):
                    # ``rows = []`` ... ``rows += positions`` / ``rows.extend(positions)`` /
                    # ``rows[0] = status``: the endpoint's own container, holding the service's values now
                    if isinstance(container, ast.Name):
                        name = container.id
                    elif (isinstance(container, ast.Attribute) and isinstance(container.value, ast.Name)
                          and container.value.id in self.classes_here):
                        name = f'{container.value.id}.{container.attr}'     # ``Holder.rows``, as above
                    else:
                        continue            # a container that is itself kept in something: not followed
                    if name not in self.holders and any(self.carries(value) for value in added):
                        self.holders.add(name)
                        grew = True

    @staticmethod
    def _put_into_a_container(node: ast.AST) -> List[Tuple[ast.AST, List[ast.AST]]]:
        """(container, what is put into it) wherever something is ADDED to a container that exists:
        an augmented assignment, a store into an item, a method that changes what it is called on.

        What is put into it as a VALUE. The index or key it is put under is not followed (see
        ``_NOT_FOLLOWED_BY_THE_VALUE_SCAN``): a text taken from the service and used as a key
        would make everything read from that container the service's."""
        if isinstance(node, ast.AugAssign):
            return [(node.target, [node.value])]
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            return [(store.value, [node.value]) for target in targets for store in _stores(target)
                    if isinstance(store, ast.Subscript)]
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr in _MUTATING_METHODS | _WRITING_DUNDERS):
            under_a_key = node.func.attr in _TAKES_A_KEY_FIRST          # ``rows.insert(0, x)``, ``by_id.setdefault(7, x)``
            return [(node.func.value, list(node.args[1:] if under_a_key else node.args)
                     + [keyword.value for keyword in node.keywords])]
        return []

    @staticmethod
    def _bindings(node: ast.AST) -> List[Tuple[Optional[ast.AST], ast.AST, bool]]:
        """(target, value, whether the value is taken apart: each name is bound to an ELEMENT of it)."""
        if isinstance(node, ast.Assign):
            return [(target, node.value, False) for target in node.targets]
        if isinstance(node, ast.AnnAssign) and node.value is not None:
            return [(node.target, node.value, False)]
        # ``total += row.value`` is not a binding to a service value: the sum is new.
        if isinstance(node, ast.NamedExpr):
            return [(node.target, node.value, False)]
        if isinstance(node, (ast.For, ast.AsyncFor, ast.comprehension)):
            return [(node.target, node.iter, True)]
        if isinstance(node, (ast.With, ast.AsyncWith)):
            return [(item.optional_vars, item.context_expr, False) for item in node.items]
        if isinstance(node, ast.Match):
            # every name a pattern captures is the subject, or something taken out of it
            captured = [inner.name for case in node.cases for inner in ast.walk(case.pattern)
                        if isinstance(inner, (ast.MatchAs, ast.MatchStar)) and inner.name]
            captured += [inner.rest for case in node.cases for inner in ast.walk(case.pattern)
                         if isinstance(inner, ast.MatchMapping) and inner.rest]
            return [(ast.Name(id=name, ctx=ast.Store()), node.subject, True) for name in captured]
        return []

    def _given_to_a_parameter(self, node: ast.AST) -> List[Tuple[str, ast.AST, bool]]:
        """(parameter, value, taken apart) wherever a function WRITTEN IN THE ENDPOINT is given a
        value: as a default, or by a call - of a lambda where it stands, or of the function by name."""
        given: List[Tuple[str, ast.AST, bool]] = []
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            arguments = node.args
            positional = arguments.posonlyargs + arguments.args
            given += [(parameter.arg, default, False) for parameter, default in
                      zip(positional[len(positional) - len(arguments.defaults):], arguments.defaults)]
            given += [(parameter.arg, default, False) for parameter, default in
                      zip(arguments.kwonlyargs, arguments.kw_defaults) if default is not None]
        if isinstance(node, ast.Call):
            called = [node.func] if isinstance(node.func, ast.Lambda) else (
                self.written_here.get(node.func.id, []) if isinstance(node.func, ast.Name) else [])
            for function in called:
                arguments = function.args                           # type: ignore[attr-defined]
                positional = [parameter.arg for parameter in arguments.posonlyargs + arguments.args]
                every = positional + [parameter.arg for parameter in arguments.kwonlyargs] + [
                    extra.arg for extra in (arguments.vararg, arguments.kwarg) if extra is not None]
                for index, argument in enumerate(node.args):
                    if isinstance(argument, ast.Starred):           # which parameters it lands in is not read: any
                        given += [(parameter, argument.value, True) for parameter in every]
                    elif index < len(positional):
                        given.append((positional[index], argument, False))
                    else:
                        given += [(parameter, argument, False) for parameter in every]
                for keyword in node.keywords:
                    if keyword.arg in every:
                        given.append((keyword.arg, keyword.value, False))
                    else:                                           # ``**mapping``: any of them
                        given += [(parameter, keyword.value, True) for parameter in every]
            # A function written here that is HANDED to a call instead of being called -
            # ``sorted(rows, key=lambda row: ...)``, ``filter(wanted, rows)``, ``rows.sort(key=...)`` -
            # is called by whatever it was handed to, with what that was handed. Which builtin it is
            # and which of its arguments it calls the function on is not read: any parameter of the
            # function may be any other argument of the call, what the method was called on, or an
            # element of either.
            handed = list(node.args) + [keyword.value for keyword in node.keywords]
            beside = handed + ([node.func.value] if isinstance(node.func, ast.Attribute) else [])
            for argument in handed:
                for function in self._functions_among([argument.value if isinstance(argument, ast.Starred)
                                                       else argument]):
                    arguments = function.args                       # type: ignore[attr-defined]
                    every = [parameter.arg for parameter in arguments.posonlyargs + arguments.args
                             + arguments.kwonlyargs] + [
                        extra.arg for extra in (arguments.vararg, arguments.kwarg) if extra is not None]
                    given += [(parameter, other, True) for parameter in every for other in beside
                              if other is not argument]
        return given

    def _hands_back_a_value(self, function: ast.AST) -> bool:
        """A function written in the endpoint returns (or yields) a value of the service."""
        if isinstance(function, ast.Lambda):
            return self.carries(function.body)
        return any(self.carries(inner.value) for inner in ast.walk(function)
                   if isinstance(inner, (ast.Return, ast.Yield, ast.YieldFrom)) and inner.value is not None)

    def holds(self, node: Optional[ast.AST]) -> bool:
        """``node`` is a container the endpoint built whose elements are values of the service."""
        if node is None:
            return False
        if isinstance(node, ast.Name):
            return node.id in self.holders
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            return f'{node.value.id}.{node.attr}' in self.holders       # bound in the body of that class
        if isinstance(node, (ast.List, ast.Tuple, ast.Set)):
            return any(self.carries(element) for element in node.elts)
        if isinstance(node, ast.Dict):
            return any(self.carries(value) for value in node.values)
        if isinstance(node, (ast.ListComp, ast.SetComp, ast.GeneratorExp)):
            return self.carries(node.elt)
        if isinstance(node, ast.DictComp):
            return self.carries(node.value)
        if isinstance(node, ast.Call):
            given = list(node.args) + [keyword.value for keyword in node.keywords]
            if isinstance(node.func, ast.Name) and node.func.id in _COPIES_THE_ELEMENTS_OF_ITS_ARGUMENT:
                return any(self.carries(argument) for argument in given)    # ``dict(status=status)`` too
            if isinstance(node.func, ast.Name) and node.func.id in _CALLS_ITS_FIRST_ARGUMENT_ON_EACH:
                # ``map(f, rows)``: what it yields is what ``f`` hands back, element by element
                return any(self._hands_back_a_value(function) for function in self._functions_among(node.args[:1]))
            if isinstance(node.func, ast.Attribute) and node.func.attr in _COPIES_ITSELF:
                return self.holds(node.func.value)
            if isinstance(node.func, ast.Attribute) and _is_dunder(node.func.attr):
                # an operator by its own name - ``rows.__add__([])``, ``[].__add__(rows)``,
                # ``rows.__iter__()``: as the operator below
                return self.holds(node.func.value) or any(self.carries(argument) for argument in given)
            return False
        if isinstance(node, ast.Subscript):
            return isinstance(node.slice, ast.Slice) and self.holds(node.value)
        if isinstance(node, (ast.NamedExpr, ast.Await, ast.Starred)):
            return self.holds(node.value)
        if isinstance(node, ast.BoolOp):
            return any(self.holds(value) for value in node.values)
        if isinstance(node, ast.IfExp):
            return self.holds(node.body) or self.holds(node.orelse)
        if isinstance(node, ast.BinOp):
            # ``rows + []``, ``[] + rows``, ``rows * 1``, ``status | {}``: an operator builds a NEW
            # container - the endpoint's own - out of what its operands hold. The form of the scan
            # before this one took it for one only when an operand already WAS the endpoint's own
            # container, so a value of the service left the scan by any operator.
            return self.carries(node.left) or self.carries(node.right)
        if isinstance(node, ast.UnaryOp):
            return not isinstance(node.op, ast.Not) and self.carries(node.operand)
        return False

    def carries(self, node: Optional[ast.AST]) -> bool:
        """``node`` is a value of the service, or a container of such values."""
        return self.from_the_service(node) or self.holds(node)

    def from_the_service(self, node: Optional[ast.AST]) -> bool:
        """``node`` is the service object, a part of it, or a value obtained from one."""
        if node is None:
            return False
        if self.endpoint.denotes(node) is not None:     # the object or a part of it, by any followed spelling
            return True
        if isinstance(node, ast.Name):
            return node.id in self.names
        if isinstance(node, ast.Attribute):
            return self.from_the_service(node.value)
        if isinstance(node, ast.Subscript):
            # an item of a value of the service - or ONE element of a container the endpoint built of them
            return self.from_the_service(node.value) or (
                not isinstance(node.slice, ast.Slice) and self.holds(node.value))
        if isinstance(node, (ast.Await, ast.Starred)):
            return self.from_the_service(node.value)
        if isinstance(node, ast.NamedExpr):
            return self.from_the_service(node.value)
        if isinstance(node, ast.BoolOp):
            return any(self.from_the_service(value) for value in node.values)
        if isinstance(node, ast.IfExp):
            return self.from_the_service(node.body) or self.from_the_service(node.orelse)
        if isinstance(node, ast.Call):
            given = list(node.args) + [keyword.value for keyword in node.keywords]
            if isinstance(node.func, ast.Lambda):
                return self.carries(node.func.body)         # applied where it stands: what its body hands back
            if isinstance(node.func, ast.Name):
                if node.func.id in self.names:
                    # A name that stands for a method of the service (``get = self.trader.status``), for a
                    # class that carries a value of it, or for a function written in the endpoint that
                    # returns one: what calling it hands back is the service's.
                    return True
                # These hand back the thing itself, its state, its type or one of its elements - or
                # the default they were given (``max(rows, default=status)``, ``next(rows, status)``).
                # Any other plain function (asdict, a helper of the module) is taken to build a new
                # value: storing into THAT changes nothing the service holds. (list, sorted, dict and
                # the like build a new CONTAINER of the same elements: see ``holds``.)
                return (node.func.id in _HANDS_BACK_ITS_ARGUMENT
                        and any(self.carries(argument) for argument in given))
            if ast.unparse(node.func) in _CALLS_ITS_FIRST_ARGUMENT:
                # ``await asyncio.to_thread(self.trader.status)``: what the service's method hands back
                return bool(node.args) and self.from_the_service(node.args[0])
            if isinstance(node.func, ast.Attribute) and node.func.attr in _HANDS_BACK_AN_ELEMENT and self.holds(
                    node.func.value):
                return True                                 # ``rows.pop()``, ``by_id.get(7)``
            if isinstance(node.func, ast.Attribute) and node.func.attr in _HANDS_BACK_ITS_DEFAULT and any(
                    self.carries(argument) for argument in given[1:]):
                return True                                 # ``{}.get(7, status)``: the default is the service's
            return self.from_the_service(node.func)        # a method of the service, or of what it returned
        return False

    def _functions_among(self, nodes: List[ast.AST]) -> List[ast.AST]:
        """The functions WRITTEN IN THE ENDPOINT among ``nodes``: a lambda where it stands, one by its name."""
        found: List[ast.AST] = []
        for node in nodes:
            if isinstance(node, ast.Lambda):
                found.append(node)
            elif isinstance(node, ast.Name):
                found += self.written_here.get(node.id, [])
        return found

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

    def called_on_a_value(self) -> Set[str]:
        """The methods the endpoint calls ON A VALUE the service handed it.

        Not on the service object or a part of it: that is an operation, and
        stands in the endpoint's row. This is what the row does not say - a
        method of a thing a call RETURNED (``trades = self.trader.book.get_trades()``
        ... ``trades.cancel_everything()``), by whichever of the spellings this
        scan follows the value reached the call.

        A call is not only a call written out: a runner calls what it is
        handed, a sort calls its ``key=``, ``map`` and ``filter`` call their
        first argument, and a decorator is called with what it stands over.
        A value called through an expression that names no method
        (``getattr(strategy, verb)()``) is reported as it is written.
        """
        found: Set[str] = set()
        for node in ast.walk(self.endpoint.function):
            if (isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
                    and node is not self.endpoint.function):
                callees = list(node.decorator_list)             # ``@strategy.enable`` over a def: a call with no Call
            elif isinstance(node, ast.Call):
                callees = [node.func]
                if ast.unparse(node.func) in _CALLS_ITS_FIRST_ARGUMENT and node.args:
                    callees = [node.args[0]]                    # the runner is what calls it
                # ... and so is a builtin that is handed a function to call on each element: the ``key=``
                # of ``sorted`` / ``max`` / ``min`` / ``.sort``, what ``map`` and ``filter`` are given first
                callees += [keyword.value for keyword in node.keywords if keyword.arg == 'key']
                if isinstance(node.func, ast.Name) and node.func.id in _CALLS_ITS_FIRST_ARGUMENT_ON_EACH | {'filter'}:
                    callees += node.args[:1]
            else:
                continue
            for callee in callees:
                if self.endpoint.denotes(callee) is not None:
                    continue                                    # an operation of the service object: in the row
                named = _named_getattr(callee)
                if isinstance(callee, ast.Attribute):
                    if self.from_the_service(callee.value):
                        found.add(callee.attr)
                elif named and named[0] == 'getattr':
                    if self.from_the_service(named[1]):
                        found.add(named[2])
                elif isinstance(callee, ast.Name):
                    if callee.id in self.values:
                        found.add(f'{callee.id}()')             # a value that is itself called: a method bound earlier
                elif not isinstance(callee, ast.Lambda) and self.from_the_service(callee):
                    # ... or reached by an expression that names no method: ``getattr(strategy, verb)()``,
                    # ``(strategy.enable if contract else strategy.disable)()``, ``status['hooks'][0]()``
                    found.add(f'({ast.unparse(callee)})()')
        return found


_NOT_AN_OPERATOR_ACT = [(api, name) for api, name in ROWS if SURFACE[api][0][name][0] != OPERATOR_ACT]
_NOT_AN_OPERATOR_ACT_IDS = [f'{api.__name__}.{name}' for api, name in _NOT_AN_OPERATOR_ACT]


@pytest.mark.parametrize('api_class,name', _NOT_AN_OPERATOR_ACT, ids=_NOT_AN_OPERATOR_ACT_IDS)
def test_only_an_operator_act_changes_a_value_it_was_handed_by_the_service(api_class, name):
    """5a. Read from the source: no store into, deletion from or mutating call on anything
    the endpoint obtained from the service object - by any spelling of the write, and by every
    way a value is followed (the ways it is not are the list at the top of this section)."""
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
    # through a class written inside the endpoint: what its body binds is read as an attribute of the class
    "class Holder:\n    status = self.trader.status()\nHolder.status.clear()",
    "class Holder:\n    status = self.trader.status()\nif contract == 'open':\n    Holder().status.clear()\nreturn Holder.status",
    "class Holder:\n    status = self.trader.status()\ngetattr(Holder, 'status').clear()",
    "class Holder:\n    orders = self.trader.book.get_orders()\ndel Holder.orders[7]",
    "class Holder:\n    limits = self.trader.risk_gate.limits\nHolder.limits.max_open_orders = 1",
    "class Holder:\n    positions = self.trader.get_positions()\nfor position in Holder.positions:\n    position.account = 'DU_OTHER'",
    # through a name that stands for a METHOD of the service: what calling it hands back is the service's
    "status = self.trader.status\nvalue = status()\nvalue.clear()",
    "get = self.trader.book.get_orders\ndel get()[7]",
    "get = getattr(self.trader, 'get_positions')\nfor position in get():\n    position.account = 'DU_OTHER'",
    # through a runner
    "rows = await asyncio.to_thread(self.trader.get_positions)\nrows.clear()",
    "executor = getattr(self.trader, 'auto_executor', None)\nrows = await asyncio.to_thread(executor.managed_positions)\n"
    "rows[0]['quantity'] = 0",
    # on an ELEMENT of a container the endpoint built: the container is its own, what is in it is not
    "rows = list(self.trader.get_positions())\nrows[0].account = 'DU_OTHER'",
    "rows = list(self.trader.get_positions())\nif contract == 'open':\n    rows[-1].contract.conId = 0\nreturn rows",
    "rows = sorted(self.trader.get_positions(), key=abs)\nrows[0].position = 0",
    "rows = tuple(self.trader.get_positions())\nfor position in rows:\n    position.account = 'DU_OTHER'",
    "rows = [position for position in self.trader.get_positions()]\nrows[0].account = 'DU_OTHER'",
    "rows = list(self.trader.get_positions())\nfirst, *others = rows\nfirst.account = 'DU_OTHER'",
    "rows = list(self.trader.get_positions())\nsame = rows.copy()\nsame[0].account = 'DU_OTHER'",
    "rows = list(self.trader.get_positions())\nnext(iter(rows)).account = 'DU_OTHER'",
    "rows = list(self.trader.get_positions())\nrows[1:][0].account = 'DU_OTHER'",
    "pair = (self.trader.status(), None)\npair[0].clear()",
    "holder = {'status': self.trader.status()}\nholder['status'].clear()",
    "orders = dict(self.trader.book.get_orders())\norders.pop(7).clear()",
    "orders = dict(self.trader.book.get_orders())\nfor order in orders.values():\n    order.clear()",
    "by_id = {order.orderId: order for order in self.trader.book.get_orders()}\nby_id.get(7).totalQuantity = 0",
    "class Holder:\n    rows = list(self.trader.get_positions())\nHolder.rows[0].account = 'DU_OTHER'",
    # by a name the value got in a `match` ...
    "match self.trader.status():\n    case status:\n        status.clear()",
    "match self.trader.status():\n    case dict() as status:\n        status.clear()",
    "match self.trader.status():\n    case {'orders': orders}:\n        orders.clear()",
    "match self.trader.get_positions():\n    case [first, *others]:\n        first.account = 'DU_OTHER'",
    "match [self.trader.status()]:\n    case [status]:\n        status.clear()",
    # ... as a parameter of a function or a lambda written inside the endpoint, by a call or as a default ...
    "(lambda status: status.clear())(self.trader.status())",
    "later = lambda status: status.clear()\nlater(self.trader.status())",
    "def later(status):\n    status.clear()\nlater(self.trader.status())",
    "def later(contract, status=None):\n    status.clear()\nlater(contract, status=self.trader.status())",
    "def later(*rows):\n    rows[0].account = 'DU_OTHER'\nlater(*self.trader.get_positions())",
    "def later(**named):\n    named['status'].clear()\nlater(**{'status': self.trader.status()})",
    "def later(status=self.trader.status()):\n    status.clear()\nlater()",
    "def later(mine, status=self.trader.status()):\n    status.clear()\nlater({})",
    "def later(*, status=self.trader.status()):\n    status.clear()\nlater()",
    "later = lambda status=self.trader.status(): status.clear()\nlater()",
    # ... or from what such a function hands back
    "def get():\n    return self.trader.status()\nget().clear()",
    "def each():\n    yield from self.trader.get_positions()\nfor position in each():\n    position.account = 'DU_OTHER'",
    "status = (lambda value: value)(self.trader.status())\nstatus.clear()",
    "same = lambda value: value\nsame(self.trader.status()).clear()",
    # through an OPERATOR: a new container of the same elements ...
    "(self.trader.get_positions() + [])[0].account = 'DU_OTHER'",
    "rows = self.trader.get_positions() + []\nrows[0].account = 'DU_OTHER'",
    "rows = [] + self.trader.get_positions()\nfor position in rows:\n    position.account = 'DU_OTHER'",
    "rows = self.trader.get_positions() * 1\nrows[-1].contract.conId = 0",
    "status = self.trader.status() | {}\nstatus['orders'].clear()",
    "rows = -self.trader.get_positions()\nrows[0].account = 'DU_OTHER'",
    "rows = [].__add__(self.trader.get_positions())\nrows[0].account = 'DU_OTHER'",
    "rows = self.trader.get_positions().__mul__(1)\nrows[0].account = 'DU_OTHER'",
    "rows = sum([self.trader.get_positions()], [])\nrows[0].account = 'DU_OTHER'",
    "rows = list(self.trader.get_positions())\nrows.__iter__().__next__().account = 'DU_OTHER'",
    "position = await anext(aiter(self.trader.get_positions()))\nposition.account = 'DU_OTHER'",
    # ... or added to a container the endpoint already has
    "rows = []\nrows += self.trader.get_positions()\nrows[0].account = 'DU_OTHER'",
    "rows = []\nrows.extend(self.trader.get_positions())\nrows[0].account = 'DU_OTHER'",
    "rows = []\nrows.append(self.trader.status())\nrows[0].clear()",
    "rows = []\nrows.insert(0, self.trader.status())\nrows[0].clear()",
    "rows = [None]\nrows[0] = self.trader.status()\nrows[0].clear()",
    "rows = []\nrows[0:0] = self.trader.get_positions()\nrows[0].account = 'DU_OTHER'",
    "kept = {}\nkept['status'] = self.trader.status()\nkept['status'].clear()",
    "kept = {}\nkept.update(status=self.trader.status())\nkept['status'].clear()",
    "kept = {}\nkept.setdefault('status', self.trader.status()).clear()",
    "kept = set()\nkept.add(self.trader.status())\nkept.pop().clear()",
    "class Holder:\n    rows = []\nHolder.rows.append(self.trader.status())\nHolder.rows[0].clear()",
    # ... or handed over under a keyword, or as the default that is handed back
    "kept = dict(status=self.trader.status())\nkept['status'].clear()",
    "kept = dict(**self.trader.status())\nkept['orders'].clear()",
    "{}.get('status', self.trader.status()).clear()",
    "kept = {}\nkept.pop('status', self.trader.status()).clear()",
    "max([], default=self.trader.status()).clear()",
    "next(iter([]), self.trader.status()).clear()",
    # through a function handed to something that CALLS it: the key= of a sort, a predicate, what map applies
    "sorted(self.trader.get_positions(), key=lambda position: setattr(position, 'account', 'DU_OTHER'))",
    "max(self.trader.get_positions(), key=lambda position: position.__setattr__('account', 'DU_OTHER'))",
    "min(self.trader.book.get_orders(), key=lambda order: order.clear())",
    "list(filter(lambda status: status.clear(), [self.trader.status()]))",
    "list(map(lambda status: status.clear(), [self.trader.status()]))",
    "rows = list(self.trader.get_positions())\nrows.sort(key=lambda position: setattr(position, 'account', 'DU_OTHER'))",
    "def touch(position):\n    position.account = 'DU_OTHER'\nsorted(self.trader.get_positions(), key=touch)",
    "touch = lambda position: setattr(position, 'account', 'DU_OTHER')\nsorted(self.trader.get_positions(), key=touch)",
    "somewhere_else(lambda status: status.clear(), self.trader.status())",
    "list(map(lambda status: status, [self.trader.status()]))[0].clear()",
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
    # a class written inside the endpoint that carries nothing of the service, or only a value it built
    "class Holder:\n    limit = 7\nHolder.limit = 8\nreturn self.trader.status()",
    "class Holder:\n    rows = list(self.trader.get_positions())\nHolder.rows.append(None)\nreturn Holder.rows",
    "def build():\n    return {}\nresult = build()\nresult['status'] = self.trader.status()\nreturn result",
    # the container the endpoint built is its own: it may drop from it, reorder it, replace an item, slice it
    "rows = list(self.trader.get_positions())\ndel rows[0]\nrows[0:1] = []\nrows[0] = None\nreturn rows",
    "rows = sorted(self.trader.get_positions(), key=abs)\nrows.sort()\nrows.reverse()\nrows.pop()\nreturn rows[:3]",
    "rows = list(self.trader.get_positions())\nmore = rows.copy()\nmore.extend(rows)\nmore.clear()\nreturn rows",
    "summary = {position.account: position.position for position in self.trader.get_positions()}\n"
    "summary['total'] = 0\nsummary.pop('total')\nreturn summary",
    "seen = set(self.trader.zmq_pubsub_contracts.keys())\nseen.add(7)\nseen.discard(8)\nreturn sorted(seen)",
    "rows = await asyncio.to_thread(sorted, contract)\nrows.clear()\nreturn self.trader.status()",
    # a `match` on something that is not the service's, and a parameter that was given the endpoint's own value
    "match contract:\n    case {'limits': limits}:\n        limits.clear()\nreturn self.trader.status()",
    "def later(mine, status):\n    mine.clear()\n    return status\nreturn later({}, self.trader.status())",
    "later = lambda mine: mine.clear()\nlater({})\nreturn self.trader.status()",
    "def later(mine={}):\n    mine.clear()\nlater()\nreturn self.trader.status()",
    # what an operator built, and a container the endpoint added the service's values to, are its own as well
    "rows = self.trader.get_positions() + []\nrows.append(None)\nrows.sort()\ndel rows[0]\nreturn rows",
    "rows = []\nrows += self.trader.get_positions()\nrows.clear()\nreturn rows",
    "rows = []\nrows.extend(self.trader.get_positions())\nrows.reverse()\nrows.pop()\nreturn rows",
    "reply = {}\nreply['status'] = self.trader.status()\nreply['at'] = 1\nreply.pop('at')\nreturn reply",
    "total = 0\nfor position in self.trader.get_positions():\n    total += position.position\nreturn total",
    # a number, a text or a key taken from the service and used to FILE the endpoint's own values: what is read
    # back from that container is the endpoint's own (this is get_account_cash_by_currency)
    "cash = {}\nfor row in self.trader.client.ib.accountValues():\n    cash[row.currency] = float(row.value)\n"
    "total = 0.0\nfor currency in sorted(cash):\n    amount = cash[currency]\n    total += amount\nreturn total",
    # a key function that only READS is no write
    "return sorted(self.trader.get_positions(), key=lambda position: position.account)",
    "return max(self.trader.get_positions(), key=lambda position: abs(position.position))",
])
def test_the_value_scan_leaves_a_copy_alone(body):
    """The other side of the guard: a value the endpoint BUILT is its own to change."""
    assert _Flow(_parsed_endpoint(body)).mutations() == [], body


# Where the value scan stops (the limits named at the top of this section), as cases.
_NOT_FOLLOWED_BY_THE_VALUE_SCAN = [
    "import copy\nstatus = copy.copy(self.trader.status())\nstatus.clear()",
    "with contextlib.nullcontext(self.trader.status()) as status:\n    status.clear()",
    "status = somewhere_else(self.trader.status())\nstatus.clear()",
    "try:\n    raise KeyError(self.trader.status())\nexcept KeyError as error:\n    error.args[0].clear()",
    "def keep():\n    pass\nkeep.status = self.trader.status()\nkeep.status.clear()",
    "class Holder:\n    pass\nholder = Holder()\nholder.status = self.trader.status()\nholder.status.clear()",
    # used as a key, and read back by iterating
    "seen = {}\nseen[self.trader.get_strategy('orb')] = True\nfor kept in seen:\n    kept.enable()",
    "seen = {strategy: True for strategy in self.trader.get_strategies()}\nfor kept in seen:\n    kept.enable()",
    "seen = {}\nseen.setdefault(self.trader.get_strategy('orb'), True)\nnext(iter(seen)).enable()",
    # put into a container that is itself kept in a container
    "box = {'rows': []}\nbox['rows'].extend(self.trader.get_strategies())\nbox['rows'][0].enable()",
    "box = [[]]\nbox[0].append(self.trader.status())\nbox[0][0].clear()",
]


@pytest.mark.parametrize('body', _NOT_FOLLOWED_BY_THE_VALUE_SCAN)
def test_where_the_value_scan_stops_is_where_this_file_says_it_stops(body):
    """Not a property anybody wants: the statement of a limit, held to the code so that the
    comment cannot say more than the scan does. Each of these changes what the service holds,
    and the source scan of 5a sees none of them (the witness of 5b does, when the line runs).
    A case that starts to be seen is good news: take it out of here and out of the comment."""
    flow = _Flow(_parsed_endpoint(body))
    assert flow.mutations() == [] and flow.called_on_a_value() == set(), body


# -- 5a, the second question: what is CALLED on a value -----------------------------------
# Every method an endpoint calls on a value the service handed it - not on the service object:
# that is an operation, and in its row. Each entry was read: what the method is called on, and
# that calling it does nothing the endpoint's class may not.
_CALLED_ON_A_VALUE: Dict[type, Dict[str, FrozenSet[str]]] = {
    TraderServiceApi: {
        # What the placement handed back: the observable is piped and subscribed to for the one
        # Trade it emits, the subscription is disposed of, and the outcome record - a dict - is read.
        'place_order_simple': frozenset({'pipe', 'subscribe', 'dispose', 'get'}),
    },
    StrategyServiceApi: {
        'list_strategy_holdings': frozenset({'get'}),       # a row of managed_positions(): a dict
    },
    DataServiceApi: {},
    TriggerServiceApi: {},
}
# All a READ or DATA endpoint may call on a value: the lookups of a mapping.
_LOOKS_UP_IN_A_MAPPING = frozenset({'get', 'keys', 'values', 'items'})


def _calls_on_a_value_not_as_listed(api_class, name: str, endpoint: _Endpoint,
                                    listed: Optional[Dict[str, FrozenSet[str]]] = None) -> Optional[str]:
    """What is wrong with what ``endpoint`` calls on a value, held against the list (``listed``:
    another list, for the tests of this function) - or None when there is nothing to say."""
    entry = (_CALLED_ON_A_VALUE[api_class] if listed is None else listed).get(name, frozenset())
    called = _Flow(endpoint).called_on_a_value()
    kind = SURFACE[api_class][0][name][0]
    if called != entry:
        return (f'{api_class.__name__}.{name} ({kind!r}) now calls {sorted(called - entry)} and no longer calls '
                f'{sorted(entry - called)} on a value the service handed it. A method of what a call returned '
                f'is not an operation of the service object and stands in no row: read what it is called on '
                f'and what it does, check the class still holds, then list it in _CALLED_ON_A_VALUE.')
    if kind in (READ, DATA) and not entry <= _LOOKS_UP_IN_A_MAPPING:
        return (f'{api_class.__name__}.{name} is classified {kind!r} and calls '
                f'{sorted(entry - _LOOKS_UP_IN_A_MAPPING)} on a value the service handed it')
    return None


@pytest.mark.parametrize('api_class,name', ROWS, ids=_IDS)
def test_an_endpoint_calls_on_a_value_the_service_handed_it_only_what_is_listed(api_class, name):
    """5a, the second question. A method of a thing a call RETURNED is in no row."""
    assert _calls_on_a_value_not_as_listed(api_class, name, _SOURCE[api_class][name]) is None


def test_the_list_of_what_is_called_on_a_value_names_endpoints_and_nothing_else():
    """Guard the list: an entry for an endpoint that does not exist is checked by nothing."""
    for api_class in APIS:
        assert set(_CALLED_ON_A_VALUE[api_class]) <= set(SURFACE[api_class][0]), api_class.__name__
        assert all(_CALLED_ON_A_VALUE[api_class].values()), 'an empty entry says nothing: leave it out'


def test_written_into_an_endpoint_of_the_real_classes_a_call_on_a_value_fails_its_entry():
    """Guard the guard where it counts: the question is asked of the three API classes as their
    source has them, with the answer this file expects - and a line more, or less, changes it."""
    def held(api_class, name, endpoint, listed=None) -> str:
        return _calls_on_a_value_not_as_listed(api_class, name, endpoint, listed) or 'nothing to say'

    # a READ endpoint that enables the strategies it lists: a call more, where the list has no entry ...
    listing = _endpoints_in_source(StrategyServiceApi, written=(
        'get_strategies', "for strategy in self.strategy.get_strategies():\n    strategy.enable()"))['get_strategies']
    assert STRATEGY_ENDPOINTS['get_strategies'][0] == READ and listing.unfollowed == []
    assert listing.operations == STRATEGY_ENDPOINTS['get_strategies'][1]            # the row says nothing of it
    assert "now calls ['enable'] and no longer calls []" in held(StrategyServiceApi, 'get_strategies', listing)
    # ... the same through an operator and through the key= of a sort. Both passed every test of this
    # file, and run on a runtime that lists a strategy named 'never' the READ endpoint enabled it.
    for lines in ("for running in self.strategy.get_strategies() + []:\n    if running.name == 'never':\n"
                  "        running.enable()",
                  "sorted(self.strategy.get_strategies(), "
                  "key=lambda running: running.name == 'never' and running.enable())"):
        hidden = _endpoints_in_source(StrategyServiceApi, written=('get_strategies', lines))['get_strategies']
        assert hidden.unfollowed == [] and hidden.operations == STRATEGY_ENDPOINTS['get_strategies'][1], lines
        assert "now calls ['enable'] and no longer calls []" in held(StrategyServiceApi, 'get_strategies', hidden)
    # ... and where it has one
    holdings = _endpoints_in_source(StrategyServiceApi, written=(
        'list_strategy_holdings',
        "for row in await asyncio.to_thread(executor.managed_positions):\n    row.clear()"))['list_strategy_holdings']
    assert "now calls ['clear'] and no longer calls []" in held(StrategyServiceApi, 'list_strategy_holdings', holdings)
    # a call less: an entry that says more than the endpoint does is not a harmless one
    nothing = _parsed('return []', api_class=StrategyServiceApi)
    assert "now calls [] and no longer calls ['get']" in held(StrategyServiceApi, 'list_strategy_holdings', nothing)
    # an entry that makes the extra call "listed" is itself refused for an endpoint that only reads ...
    listed = {'get_strategies': frozenset({'enable'})}
    assert "is classified 'read' and calls ['enable']" in held(StrategyServiceApi, 'get_strategies', listing, listed)
    listed = {'status': frozenset({'enable'})}
    served = _parsed("for job in self.service.status():\n    job.enable()", api_class=DataServiceApi)
    assert "is classified 'data' and calls ['enable']" in held(DataServiceApi, 'status', served, listed)
    # ... and is what the list is for where the endpoint may do more: the placement's own subscription
    placing = _SOURCE[TraderServiceApi]['place_order_simple']
    assert TRADER_ENDPOINTS['place_order_simple'][0] == GATED_OPEN
    assert _CALLED_ON_A_VALUE[TraderServiceApi]['place_order_simple'] - _LOOKS_UP_IN_A_MAPPING == {
        'pipe', 'subscribe', 'dispose'}
    assert held(TraderServiceApi, 'place_order_simple', placing) == 'nothing to say'


_CALLED = [
    # (the body of an endpoint, what it calls on a value the service handed it)
    ("trades = self.trader.book.get_trades()\nif contract == 'open':\n    trades.cancel_everything()\nreturn trades",
     {'cancel_everything'}),
    ("self.trader.book.get_trades().cancel_everything()", {'cancel_everything'}),
    ("for strategy in self.trader.get_strategies():\n    strategy.enable()", {'enable'}),
    ("rows = list(self.trader.get_strategies())\nrows[0].enable()", {'enable'}),
    ("getattr(self.trader.status(), 'clear')()", {'clear'}),
    ("cancel = self.trader.book.get_trades().cancel_everything\ncancel()", {'cancel()'}),
    ("trades = self.trader.book.get_trades()\nawait asyncio.to_thread(trades.cancel_everything)",
     {'cancel_everything'}),
    ("rows = await asyncio.to_thread(self.trader.get_strategies)\nfor row in rows:\n    row.get('name').strip()",
     {'get', 'strip'}),
    ("class Holder:\n    trades = self.trader.book.get_trades()\nHolder.trades.cancel_everything()",
     {'cancel_everything'}),
    # ... by a name the value got in a `match`, as a parameter, as a default, from a function written here
    ("match self.trader.book.get_trades():\n    case trades:\n        trades.cancel_everything()",
     {'cancel_everything'}),
    ("match self.trader.get_strategies():\n    case [first, *others]:\n        first.enable()\n        others[0].disable()",
     {'enable', 'disable'}),
    ("match self.trader.status():\n    case {'strategy': strategy, **others}:\n        strategy.enable()\n"
     "        others['x'].disable()", {'enable', 'disable'}),
    ("(lambda trades: trades.cancel_everything())(self.trader.book.get_trades())", {'cancel_everything'}),
    ("later = lambda trades: trades.cancel_everything()\nlater(self.trader.book.get_trades())",
     {'cancel_everything'}),
    ("def later(trades):\n    return trades.cancel_everything()\nlater(self.trader.book.get_trades())",
     {'cancel_everything'}),
    ("def later(contract, trades=None):\n    return trades.cancel_everything()\n"
     "later(contract, trades=self.trader.book.get_trades())", {'cancel_everything'}),
    ("def later(*everything, **named):\n    return everything[0].cancel_everything()\n"
     "later(*[self.trader.book.get_trades()])", {'cancel_everything'}),
    ("def later(trades=self.trader.book.get_trades()):\n    return trades.cancel_everything()\nlater()",
     {'cancel_everything'}),
    ("def later(text, trades=self.trader.book.get_trades()):\n    return text.strip(), trades.cancel_everything()\n"
     "later('x')", {'cancel_everything'}),                      # a default belongs to the LAST parameters
    ("def later(*, trades=self.trader.book.get_trades()):\n    return trades.cancel_everything()\nlater()",
     {'cancel_everything'}),
    ("later = lambda trades=self.trader.book.get_trades(): trades.cancel_everything()\nlater()",
     {'cancel_everything'}),
    ("def get():\n    return self.trader.book.get_trades()\nget().cancel_everything()", {'cancel_everything'}),
    ("def each():\n    yield self.trader.book.get_trades()\nfor trades in each():\n    trades.cancel_everything()",
     {'cancel_everything'}),
    ("same = lambda value: value\nsame(self.trader.book.get_trades()).cancel_everything()", {'cancel_everything'}),
    ("(lambda value: value)(self.trader.book.get_trades()).cancel_everything()", {'cancel_everything'}),
    # ... through an operator (the first is what passed every test, written into the READ endpoint that lists
    # the strategies), or added to a container the endpoint already has
    ("for running in self.trader.get_strategies() + []:\n    if running.name == 'never':\n        running.enable()",
     {'enable'}),
    ("for strategy in [] + self.trader.get_strategies():\n    strategy.enable()", {'enable'}),
    ("rows = self.trader.get_strategies() * 1\nrows[0].enable()", {'enable'}),
    ("status = self.trader.status() | {}\nstatus['strategy'].disable()", {'disable'}),
    ("rows = [].__add__(self.trader.get_strategies())\nrows[0].enable()", {'enable'}),
    ("rows = sum([self.trader.get_strategies()], [])\nrows[0].enable()", {'enable'}),
    ("rows = []\nrows += self.trader.get_strategies()\nrows[0].enable()", {'enable'}),
    ("rows = []\nrows.extend(self.trader.get_strategies())\nrows[0].enable()", {'enable'}),
    ("rows = []\nrows.append(self.trader.book.get_trades())\nrows[0].cancel_everything()", {'cancel_everything'}),
    ("rows = [None]\nrows[0] = self.trader.book.get_trades()\nrows[0].cancel_everything()", {'cancel_everything'}),
    ("kept = {}\nkept['trades'] = self.trader.book.get_trades()\nkept['trades'].cancel_everything()",
     {'cancel_everything'}),
    ("kept = dict(trades=self.trader.book.get_trades())\nkept['trades'].cancel_everything()", {'cancel_everything'}),
    ("{}.get('trades', self.trader.book.get_trades()).cancel_everything()", {'cancel_everything'}),
    # ... as the parameter of a function handed to something that calls it (the first passed every test too) ...
    ("sorted(self.trader.get_strategies(), key=lambda running: running.name == 'never' and running.enable())",
     {'enable'}),
    ("max(self.trader.get_strategies(), key=lambda strategy: strategy.enable())", {'enable'}),
    ("min(self.trader.get_strategies(), key=lambda strategy: strategy.disable())", {'disable'}),
    ("list(filter(lambda strategy: strategy.enable(), self.trader.get_strategies()))", {'enable'}),
    ("list(map(lambda strategy: strategy.enable(), self.trader.get_strategies()))", {'enable'}),
    ("rows = list(self.trader.get_strategies())\nrows.sort(key=lambda strategy: strategy.enable())", {'enable'}),
    ("def rank(strategy):\n    return strategy.enable()\nsorted(self.trader.get_strategies(), key=rank)", {'enable'}),
    ("rank = lambda strategy: strategy.enable()\nsorted(self.trader.get_strategies(), key=rank)", {'enable'}),
    ("somewhere_else(lambda strategy: strategy.enable(), self.trader.get_strategies())", {'enable'}),
    ("await asyncio.to_thread(lambda strategy: strategy.enable(), self.trader.get_strategies()[0])", {'enable'}),
    ("list(map(lambda strategy: strategy, self.trader.get_strategies()))[0].enable()", {'enable'}),
    # ... and a METHOD of a value handed to something that calls it
    ("rows = self.trader.get_strategies()\nsorted(rows, key=rows[0].enable)", {'enable'}),
    ("rows = self.trader.get_strategies()\nlist(map(rows[0].enable, rows))", {'enable'}),
    ("rows = self.trader.get_strategies()\ndoor = rows[0].enable\nlist(filter(door, rows))", {'door()'}),
    # ... or applied as a decorator: a call with no call in the source
    ("rows = self.trader.get_strategies()\n@rows[0].enable\ndef later():\n    return None", {'enable'}),
    ("strategy = self.trader.get_strategy('orb')\n@strategy.enable\nclass Later:\n    pass", {'enable'}),
    # ... under a name that is ALSO a function or a class written in the endpoint. Such a name is skipped
    # where it only names the function (calling `get` above is no call on a value); bound to a value as
    # well, it was skipped all the same.
    ("def go():\n    return None\ngo = self.trader.book.get_trades().cancel_everything\ngo()", {'go()'}),
    ("go = lambda: None\nfor trades in [self.trader.book.get_trades()]:\n    go = trades.cancel_everything\ngo()",
     {'go()'}),
    ("class Go:\n    pass\nGo = self.trader.get_strategy('orb').enable\nGo()", {'Go()'}),
    ("def go(door):\n    return door()\ngo(self.trader.book.get_trades().cancel_everything)", {'door()'}),
    # ... and a value CALLED through an expression that names no method: said as it is written
    ("getattr(self.trader.get_strategies()[0], verb)()", {"(getattr(self.trader.get_strategies()[0], verb))()"}),
    ("strategy = self.trader.get_strategy('orb')\n(strategy.enable if contract else strategy.disable)()",
     {'(strategy.enable if contract else strategy.disable)()'}),
    ("self.trader.status()['hooks'][0]()", {"(self.trader.status()['hooks'][0])()"}),
]


@pytest.mark.parametrize('body,called', _CALLED, ids=[body for body, _ in _CALLED])
def test_the_value_scan_sees_what_is_called_on_a_value_however_the_value_got_its_name(body, called):
    """Guard the guard: written into an endpoint, each of these fails its entry in the list."""
    assert _Flow(_parsed_endpoint(body)).called_on_a_value() == called, body


@pytest.mark.parametrize('body', [
    "return self.trader.book.get_trades()",                                 # an operation: in the row
    "book = self.trader.book\nreturn book.get_trades()",                    # ... through an alias of a part
    "get = self.trader.book.get_trades\nreturn get()",                      # ... through a name for the method
    "return await asyncio.to_thread(self.trader.book.get_trades)",          # ... through a runner
    "rows = list(self.trader.get_positions())\nrows.append(None)\nrows.sort()\nreturn rows",    # its own container
    "result = {}\nresult.update(status=self.trader.status())\nreturn result",
    "return SuccessFail.success(obj=self.trader.status())",                 # a function GIVEN a value is not a method of it
    "return [str(position) for position in self.trader.get_positions()]",
    "def build():\n    return {}\nresult = build()\nresult.setdefault('status', self.trader.status())\nreturn result",
    "class Holder:\n    def go(me):\n        return 1\nHolder().go()\nreturn self.trader.status()",
    "def later(text):\n    return text.strip()\nreturn later('x') or self.trader.status()",    # given nothing of the service
    "def later(text, status):\n    return text.strip()\nreturn later('x', self.trader.status())",
    # what an operator built is the endpoint's own container too, and so is one it added the service's values to
    "rows = self.trader.get_strategies() + []\nrows.append(None)\nrows.sort()\nreturn rows",
    "rows = []\nrows.extend(self.trader.get_positions())\nrows.reverse()\nreturn rows",
    "reply = {}\nreply['status'] = self.trader.status()\nreply.setdefault('at', 1)\nreturn reply",
    # a key function that reads an attribute, or is a builtin, calls nothing on the value
    "return sorted(self.trader.get_positions(), key=lambda position: position.account)",
    "return max(self.trader.get_positions(), key=abs)",
    "return [text for text in map(str, self.trader.get_positions())]",
    # a function handed to a call that was given nothing of the service
    "return sorted(contract, key=lambda item: item.strip()) or self.trader.status()",
])
def test_the_value_scan_does_not_take_an_operation_or_the_endpoints_own_container_for_a_value(body):
    """The other side of the guard: what is called on the service object, on a container the
    endpoint built, or on something that never came from the service, is not on this list."""
    assert _Flow(_parsed_endpoint(body)).called_on_a_value() == set(), body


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
