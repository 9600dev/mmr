"""Evaluating a contract never changes what another thread sees.

THE HARM. Contracts on the pure kernel are evaluated at runtime, on the order
path: ``structural_rejection`` for every order at the placement chokepoint,
``reducible_quantity`` for every holding on every management pass,
``split_order`` and ``reduces_exposure`` for every order that is classified.
deal's purity decorators - ``@deal.has()``, and ``@deal.pure``, which is
``has()`` plus ``safe`` - enforce "no I/O" by REPLACING ``socket.socket``,
``sys.stdout`` and ``sys.stderr`` for the duration of the call, for the whole
process. The services are multi-threaded (the executor's worker, ``to_thread``
journal and history writes, the publisher thread). For those microseconds
every other thread lives in a process where opening a socket raises
``OfflineContractError`` and a log line written through a handler that looks
``sys.stdout`` up when it writes - Rich's console handler, the configured one
- raises ``SilentContractError`` INTO THE CODE THAT LOGGED.

Measured 2026-12-10 on the production functions, deal 4.24.6:

  * one thread calling ``structural_rejection`` in a loop for three seconds:
    a second thread's ``socket.socket()`` raised OfflineContractError 191,162
    times;
  * one thread calling ``reducible_quantity``: 419 of a second thread's 718
    ``logger.info`` calls through ``rich.logging.RichHandler`` raised.

In production the window is one small call and needs a thread switch inside
it, so it is rare. It is also an exception injected into another thread at
exactly the moments orders are being decided, by the verification layer.

THE PROPERTY. A contracted call leaves ``socket.socket``, ``sys.stdout`` and
``sys.stderr`` alone at every instant. Stated three ways, because each sees
what the others cannot:

  1. behaviour - the calling thread watches the three names at every Python
     call and return inside the contracted call (``sys.setprofile``): exact
     and deterministic, for the hot-path functions this file knows how to call;
  2. contract objects - no production function carries a deal ``Has``
     contract, however it was spelled (an alias, ``deal.chain``, a factory);
  3. source - nothing under ``trader/`` names ``deal.has`` or ``deal.pure``.

What replaces the runtime purity check is nothing at runtime. That these
functions do no I/O is visible in their source and is what the CrossHair and
mutation passes already assume; a check that makes the process lie to its
other threads is not worth having. ``@deal.safe`` (the other half of ``pure``:
the function raises nothing) patches nothing and stays.
"""

from __future__ import annotations

import ast
import importlib
import pathlib
import socket
import sys

import deal
import pytest

REPO = pathlib.Path(__file__).resolve().parent.parent.parent

# (module, function, arguments): contracted functions on the order and data
# paths, each with one ordinary call.
HOT_PATH = [
    ('trader.trading.order_structure', 'structural_rejection', ('BUY', 10.0, 'LMT', 12.5, 0.0)),
    ('trader.trading.order_math', 'reducible_quantity', (140.0, 100.0)),
    ('trader.trading.order_math', 'whole_shares_for_notional', (1000.0, 12.5, 1.0)),
    ('trader.trading.order_math', 'order_notional', ((12.5, 12.4), 80.0, 1.0)),
    ('trader.trading.order_split', 'split_order', ('SELL', 100.0, 140.0)),
    ('trader.trading.exit_class', 'reduces_exposure', ('SELL', 100.0, 40.0)),
    ('trader.trading.protective_stop', 'protective_stop_plan', (100.0, 100.0, 50.0, 8.0)),
    ('trader.trading.position_sizing', 'compute_atr', ([11.0, 12.0, 13.0], [9.0, 10.0, 11.0], [10.0, 11.0, 12.0], 2)),
    ('trader.trading.position_sizing', '_confidence_scale', (0.5, 0.7)),
    ('trader.trading.position_sizing', '_volatility_multiplier', (0.02, 0.035, 0.5, 2.0)),
    ('trader.data.proposal_transitions', 'is_valid_transition', ('PENDING', 'APPROVED')),
    ('trader.data.proposal_transitions', 'is_known_status', ('PENDING',)),
    ('trader.data.adjustment_seams', 'basis_verdict', ([10.0, 11.0, 12.0], [10.0, 11.0, 12.0])),
    ('trader.data.bar_quality', 'is_test_ticker', ('ZVZZT',)),
    ('trader.data.bar_quality', 'explained_by_split', (-0.5, 2.0, 1.0)),
]


def _replaced_during(function, arguments):
    """Which of the three process-wide names were not the real ones at some point of the call."""
    real_socket, real_stdout, real_stderr = socket.socket, sys.stdout, sys.stderr
    seen = set()

    def watch(frame, event, arg):
        if socket.socket is not real_socket:
            seen.add('socket.socket')
        if sys.stdout is not real_stdout:
            seen.add('sys.stdout')
        if sys.stderr is not real_stderr:
            seen.add('sys.stderr')

    previous = sys.getprofile()
    sys.setprofile(watch)
    try:
        function(*arguments)
    finally:
        sys.setprofile(previous)
    return sorted(seen)


def _contracted_functions():
    """(module, function name) of every function under trader/ that carries a deal decorator."""
    found = []
    for path in sorted((REPO / 'trader').rglob('*.py')):
        tree = ast.parse(path.read_text())
        module = str(path.relative_to(REPO)).removesuffix('.py').replace('/', '.')
        for node in tree.body:
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for decorator in node.decorator_list:
                root = decorator.func if isinstance(decorator, ast.Call) else decorator
                while isinstance(root, ast.Attribute):
                    root = root.value
                if isinstance(root, ast.Name) and root.id == 'deal':
                    found.append((module, node.name))
                    break
    return found


def test_the_watcher_sees_a_replacement_when_there_is_one():
    """The instrument itself: a function that swaps the names is caught, a plain one is not."""
    @deal.has()
    def patched(x):
        return x + 1

    def plain(x):
        return x + 1

    assert _replaced_during(patched, (1,)) == ['socket.socket', 'sys.stderr', 'sys.stdout']
    assert _replaced_during(plain, (1,)) == []


@pytest.mark.xfail(strict=True, reason=(
    'R-01: @deal.has() / @deal.pure replace socket.socket, sys.stdout and sys.stderr process-wide '
    'during every contracted call; another thread that logs or opens a socket then raises'))
@pytest.mark.parametrize('module, name, arguments', HOT_PATH, ids=[f'{m.rsplit(".", 1)[1]}.{n}' for m, n, _ in HOT_PATH])
def test_a_contracted_call_never_replaces_the_process_streams_or_the_socket_class(module, name, arguments):
    function = getattr(importlib.import_module(module), name)
    assert _replaced_during(function, arguments) == []


def test_the_hot_path_list_is_made_of_contracted_functions():
    """A function that lost its contracts would pass the test above for the wrong reason."""
    contracted = set(_contracted_functions())
    assert [(m, n) for m, n, _ in HOT_PATH if (m, n) not in contracted] == []


@pytest.mark.xfail(strict=True, reason=(
    'R-01: production functions carry deal Has contracts (@deal.has() / @deal.pure), '
    'which patch the process while they are evaluated'))
def test_no_production_function_carries_a_contract_that_patches_the_process():
    functions = _contracted_functions()
    assert len(functions) >= 30, 'the scan found too few contracted functions to mean anything'
    offenders = []
    for module, name in functions:
        function = getattr(importlib.import_module(module), name)
        kinds = [type(contract).__name__ for contract in deal.introspection.get_contracts(function)]
        if 'Has' in kinds:
            offenders.append(f'{module}.{name}')
    assert offenders == []


@pytest.mark.xfail(strict=True, reason=(
    'R-01: trader/ names deal.has / deal.pure, the decorators that patch the process at runtime'))
def test_nothing_under_trader_names_the_patching_decorators():
    offenders = []
    for path in sorted((REPO / 'trader').rglob('*.py')):
        tree = ast.parse(path.read_text())
        relative = str(path.relative_to(REPO))
        for node in ast.walk(tree):
            if (isinstance(node, ast.Attribute) and node.attr in ('has', 'pure')
                    and isinstance(node.value, ast.Name) and node.value.id == 'deal'):
                offenders.append(f'{relative}:{node.lineno} deal.{node.attr}')
            elif isinstance(node, ast.ImportFrom) and node.module == 'deal':
                for alias in node.names:
                    if alias.name in ('has', 'pure'):
                        offenders.append(f'{relative}:{node.lineno} from deal import {alias.name}')
    assert offenders == []
