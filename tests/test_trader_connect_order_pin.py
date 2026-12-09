"""A structural pin on ``Trader.connect()``: nothing that serves exists above the account pin.

``tests/test_trader_connect_composition.py`` runs connect() and observes the order. That shows
the order on the paths the harness takes; it cannot show that an endpoint was not put behind a
branch nobody takes, or that the pin did not become conditional. This file reads the source of
``connect()`` instead and states, for ALL paths through it:

    * the pin (``_assert_account_pinned``) is called exactly once, unconditionally, after the
      IB handshake;
    * above it there is no call of anything imported from ``trader.messaging.clientserver``
      (every endpoint class lives there), no ``self.run(...)`` and no serve / start / bind;
    * a refusal closes the IB socket and is re-raised - nothing else;
    * the gate, the on-disk filter, the tracker's event store and the executioner are built
      unconditionally before the statement that serves RPC, and that statement is the last one.

Verification plan, wave 2, G72 (X01-D25, X01-D26): the wrong implementations 'RPC served before
the pin', 'the pin moved below serve', 'a refusal no longer disconnects' and 'a refusal is logged
and start-up continues' passed every test that existed.
"""
import ast
import pathlib

SOURCE = pathlib.Path(__file__).resolve().parents[1] / 'trader' / 'trading' / 'trading_runtime.py'
TREE = ast.parse(SOURCE.read_text())

SERVING_METHODS = {'serve', 'start', 'bind', 'listen'}


def _connect() -> ast.FunctionDef:
    (trader,) = [node for node in TREE.body if isinstance(node, ast.ClassDef) and node.name == 'Trader']
    (connect,) = [node for node in trader.body if isinstance(node, ast.FunctionDef) and node.name == 'connect']
    return connect


def _start_up_statements() -> list[ast.stmt]:
    """The statements of connect()'s single try block: the start-up sequence itself."""
    tries = [node for node in _connect().body if isinstance(node, ast.Try)]
    assert len(tries) == 1, 'connect() is expected to be one try block around the start-up sequence'
    return tries[0].body


def _messaging_names() -> set[str]:
    """Every name trading_runtime imports from the module the ZMQ endpoint classes live in."""
    names: set[str] = set()
    for node in TREE.body:
        if isinstance(node, ast.ImportFrom) and node.module == 'trader.messaging.clientserver':
            names |= {alias.asname or alias.name for alias in node.names}
    assert {'RPCServer', 'MultithreadedTopicPubSub', 'MessageBusServer', 'RPCClient'} <= names
    return names


def _dotted(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return f'{_dotted(node.value)}.{node.attr}'
    if isinstance(node, ast.Subscript):                      # RPCServer[bus.TraderServiceApi]
        return _dotted(node.value)
    if isinstance(node, ast.Call):
        return _dotted(node.func)
    return ''


def _calls(nodes) -> list[ast.Call]:
    found = []
    for node in nodes:
        found += [child for child in ast.walk(node) if isinstance(child, ast.Call)]
    return found


def _is_pin_call(call: ast.Call) -> bool:
    return _dotted(call.func) == 'self._assert_account_pinned'


def _pin_index(statements: list[ast.stmt]) -> int:
    """Index of the top-level statement that contains the pin call."""
    holders = [index for index, statement in enumerate(statements)
               if any(_is_pin_call(call) for call in _calls([statement]))]
    assert len(holders) == 1, f'the pin must be called from exactly one top-level statement, found {holders}'
    return holders[0]


def _index_of(statements: list[ast.stmt], dotted_call: str) -> int:
    holders = [index for index, statement in enumerate(statements)
               if any(_dotted(call.func) == dotted_call for call in _calls([statement]))]
    assert holders, f'connect() no longer calls {dotted_call}'
    return holders[0]


def _serving_calls(nodes) -> list[str]:
    messaging = _messaging_names()
    found = []
    for call in _calls(nodes):
        name = _dotted(call.func)
        if name.split('.')[0] in messaging or name == 'self.run' or name.split('.')[-1] in SERVING_METHODS:
            found.append(f'{name} (line {call.lineno})')
    return found


class TestThePinComesFirst:
    def test_the_pin_is_called_once_and_unconditionally(self):
        statements = _start_up_statements()
        all_pin_calls = [call for call in _calls([_connect()]) if _is_pin_call(call)]
        assert len(all_pin_calls) == 1
        holder = statements[_pin_index(statements)]
        # Directly in the start-up sequence, inside its own try (the refusal handler): not under
        # an `if`, a loop or a `with` that could skip it.
        assert isinstance(holder, ast.Try)
        assert any(_is_pin_call(call) for call in _calls(holder.body))
        assert not any(isinstance(node, (ast.If, ast.For, ast.While, ast.With, ast.Match))
                       for statement in holder.body for node in ast.walk(statement))

    def test_the_pin_follows_the_ib_handshake_and_reads_what_the_login_manages(self):
        statements = _start_up_statements()
        pin = _pin_index(statements)
        assert _index_of(statements, 'self.client.connect') < pin
        managed = _index_of(statements, 'self.client.ib.managedAccounts')
        assert _index_of(statements, 'self.client.connect') < managed < pin
        (pin_call,) = [call for call in _calls([statements[pin]]) if _is_pin_call(call)]
        (argument,) = pin_call.args
        (assigned,) = statements[managed].targets
        assert isinstance(argument, ast.Name) and argument.id == assigned.id       # judged on what was read

    def test_nothing_that_serves_is_built_started_or_run_above_the_pin(self):
        statements = _start_up_statements()
        above = statements[:_pin_index(statements)]
        assert _serving_calls(above) == []

    def test_every_endpoint_is_built_below_the_pin(self):
        statements = _start_up_statements()
        below = statements[_pin_index(statements) + 1:]
        built = {name.split(' ')[0] for name in _serving_calls(below)}
        assert _messaging_names() & {'RPCServer', 'MultithreadedTopicPubSub', 'MessageBusServer', 'RPCClient'} <= built
        # ... and there is none anywhere else in connect() (an except branch, a nested helper).
        everywhere = _serving_calls([_connect()])
        assert sorted(everywhere) == sorted(_serving_calls(below))


class TestARefusalEndsTheStart:
    def test_a_refusal_closes_the_socket_and_is_re_raised(self):
        statements = _start_up_statements()
        holder = statements[_pin_index(statements)]
        (handler,) = holder.handlers
        assert _dotted(handler.type) == 'AccountNotPinnedError'
        assert handler.name is None                                    # nothing reads the refusal: it only travels
        *before, last = handler.body
        assert isinstance(last, ast.Raise) and last.exc is None        # the same refusal, re-raised
        assert [_dotted(call.func) for call in _calls(before)] == ['self.client.ib.disconnect']
        assert holder.orelse == [] and holder.finalbody == []

    def test_the_refusal_is_not_caught_and_turned_into_something_else_on_the_way_out(self):
        (outer,) = [node for node in _connect().body if isinstance(node, ast.Try)]
        handlers = {_dotted(handler.type) if not isinstance(handler.type, ast.Tuple)
                    else tuple(_dotted(element) for element in handler.type.elts): handler
                    for handler in outer.handlers}
        refusal = handlers['AccountNotPinnedError']
        (only,) = refusal.body
        assert isinstance(only, ast.Raise) and only.exc is None
        # It is listed BEFORE the catch-all that wraps everything else.
        order = list(handlers)
        assert order.index('AccountNotPinnedError') < order.index('Exception')

    def test_the_retry_decorator_does_not_run_a_refused_start_again(self):
        (decorator,) = _connect().decorator_list
        assert _dotted(decorator.func) == 'backoff.on_exception'
        retried = decorator.args[1]
        names = {_dotted(element) for element in retried.elts}
        assert names == {'ConnectionRefusedError', 'TimeoutError'}


class TestEveryGateIsBuiltBeforeRpcIsServed:
    def test_serving_rpc_is_the_last_statement_of_the_start_up_sequence(self):
        last = _start_up_statements()[-1]
        assert isinstance(last, ast.Expr)
        assert _dotted(last.value.func) == 'self.run'
        (served,) = last.value.args
        assert _dotted(served.func) == 'self.zmq_rpc_server.serve'
        serves = [name for name in _serving_calls([_connect()]) if name.split(' ')[0].endswith('.serve')]
        assert len(serves) == 1

    def test_the_gate_the_filter_the_tracker_store_and_the_executioner_are_unconditional_and_earlier(self):
        statements = _start_up_statements()
        serve = len(statements) - 1
        pin = _pin_index(statements)

        def assigned_at(target: str) -> int:
            holders = [index for index, statement in enumerate(statements)
                       if isinstance(statement, ast.Assign) and [_dotted(t) for t in statement.targets] == [target]]
            assert len(holders) == 1, f'{target} must be assigned by exactly one unconditional statement'
            return holders[0]

        def called_at(dotted_call: str) -> int:
            holders = [index for index, statement in enumerate(statements)
                       if isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Call)
                       and _dotted(statement.value.func) == dotted_call]
            assert len(holders) == 1, f'{dotted_call} must be one unconditional statement'
            return holders[0]

        gate = assigned_at('self.risk_gate')
        assert _dotted(statements[gate].value.func) == 'RiskGate'
        (limits, store) = statements[gate].value.args
        assert _dotted(limits.func) == 'RiskLimits.load' and _dotted(store) == 'self.event_store'
        attach = assigned_at('self.risk_gate.trading_filter')
        assert _dotted(statements[attach].value.func) == 'ReloadingTradingFilter'
        tracker = called_at('self.order_tracker.set_event_store')
        executioner = called_at('self.executioner.connect')
        assert pin < assigned_at('self.event_store') < gate < attach < serve
        assert gate < serve and tracker < serve and executioner < serve
        assert assigned_at('self.executioner') < executioner
