"""One door to the broker - pinned in the source, not held by convention.

Every order MMR sends reaches Interactive Brokers through one call
(``IBAIORx.subscribe_place_order`` -> ``ib.placeOrder``), that call has one
caller (the placement chokepoint, ``TradeExecutioner.subscribe_place_order_direct``,
which takes only an ``ApprovedOrder``), and the chokepoint has five. Cancels
are sent from three places. The global cancel lives in a method nothing calls.

All of that is true of the source at bb94882 and nothing said so: a second
``ib.placeOrder``, a direct ``client.subscribe_place_order``, a raw cancel, a
token-less sink and an RPC endpoint reaching ``reqGlobalCancel`` were added
together and 3,000 tests and the type gate stayed green (gap register G01,
S01-D28). These tests walk the AST of every production source file, so a new
call site - a new door - fails the suite until someone looks at it and writes
it into the table below.

What a pin like this can and cannot do: it sees every attribute reference
and definition spelled with a door's name, and every string constant that
names one - alone (``getattr(ib, 'placeOrder')``) or inside a dotted path
(``operator.attrgetter('ib.placeOrder')``) - in any file. It does not see a
name assembled at run time. It is a guard against a door added by accident
or in passing, which is how doors get added.
"""

import ast
import collections
import pathlib
import re
import subprocess

from typing import Dict, Iterator, List, Tuple

import pytest


REPO = pathlib.Path(__file__).resolve().parent.parent

# Every directory that holds production Python, and the stray files at the root.
ROOTS = ('trader', 'web', 'pycron', 'scripts', 'strategies', 'skills', 'research')

EXECUTIONER = 'trader/trading/executioner.py'
RUNTIME = 'trader/trading/trading_runtime.py'
IBRX = 'trader/listeners/ibreactive.py'
REACH = 'scripts/execution_reach.py'
QUEUE = 'trader/common/orders_first.py'

# door -> {(file, enclosing scope): number of references}. A reference is the
# attribute or the bare name, called or not: `f = ib.placeOrder` is a door too.
REFERENCES: Dict[str, Dict[Tuple[str, str], int]] = {
    # ib_async: the only calls that create, change or cancel an order at IB.
    'placeOrder': {
        (IBRX, 'IBAIORx.subscribe_place_order'): 1,
    },
    'cancelOrder': {
        (EXECUTIONER, 'TradeExecutioner._coordinate_reduction'): 1,   # an exit displacing its owner's own working exits
        (EXECUTIONER, 'TradeExecutioner.cancel_order_id'): 1,         # `mmr cancel` / cancel-all, this client's orders only
        (RUNTIME, 'Trader._place_expressive_order._cancel_trade_safely'): 1,   # rollback of a bracket's own legs
    },
    'reqGlobalCancel': {
        (RUNTIME, 'Trader.red_button'): 1,
    },
    'whatIfOrderAsync': {
        (RUNTIME, 'Trader.check_order_margin'): 1,                    # a margin preview; never transmits
    },
    'whatIfOrder': {},
    'exerciseOptions': {},
    # ib_async's raw wire: an order could be encoded by hand. The queue between ib_async and the socket is ours since 2026-12-24: it hands on,
    # as they are, the messages that ib_async has encoded, builds none and is given none by MMR's own code. That each goes out once and
    # unchanged is held by tests/test_orders_before_market_data.py. The three: the frame to the socket, and itself again when there is room, or
    # when one could not be written.
    'sendMsg': {
        (QUEUE, 'OrdersFirst._send'): 1,
        (QUEUE, 'OrdersFirst._wake_for_the_rest'): 1,
        (QUEUE, 'OrdersFirst.sendMsg'): 1,
    },
    'sendProto': {},
    # MMR's own two steps to ib.placeOrder.
    'subscribe_place_order': {
        (EXECUTIONER, 'TradeExecutioner.subscribe_place_order_direct'): 1,
    },
    'subscribe_place_order_direct': {
        (EXECUTIONER, 'TradeExecutioner.place_order'): 1,                       # the direct path (buy / sell / close)
        (RUNTIME, 'Trader._place_expressive_order._place_and_wait'): 1,         # approve, AutoExecutor, emergency close
        (RUNTIME, 'Trader._resize_position'): 1,                                # the server-side trim
        (RUNTIME, 'Trader._place_standalone_order'): 1,                         # protect
        (RUNTIME, 'Trader._restore_displaced'): 1,                              # putting back exits a failed order displaced
    },
    # The global cancel's only caller would be this name. It has none.
    'red_button': {},
}

# door -> where a function of that name is DEFINED. A second definition is a second sink.
DEFINITIONS: Dict[str, List[Tuple[str, str]]] = {
    'subscribe_place_order': [(IBRX, 'IBAIORx.subscribe_place_order')],
    'subscribe_place_order_direct': [(EXECUTIONER, 'TradeExecutioner.subscribe_place_order_direct')],
    'red_button': [(RUNTIME, 'Trader.red_button')],
    'sendMsg': [(QUEUE, 'OrdersFirst.sendMsg')],
}

DOORS = sorted(REFERENCES)

# door -> {(file, enclosing scope): number of string constants that name it}. These are log and
# error messages - prose for a person. They are listed because a string is also how a door is
# reached without an attribute: a new one must be looked at before it joins them.
MENTIONS: Dict[str, Dict[Tuple[str, str], int]] = {
    'placeOrder': {
        (RUNTIME, 'Trader.settle_order_reservation'): 1,              # why a settlement is refused
    },
    'subscribe_place_order': {
        (IBRX, 'IBAIORx.subscribe_place_order'): 2,                   # its own error and log line
    },
    'whatIfOrder': {
        (RUNTIME, 'Trader._margin_impact_or_refusal'): 2,             # "whatIfOrder failed": the leverage refusal
        (RUNTIME, 'Trader.check_order_margin'): 3,                    # the margin preview's own errors
        ('trader/trading/not_permitted.py', '<module>'): 1,           # the pattern that reads IB's reason out of that refusal, for the screen
    },
    # NOT prose: the execution model's reach ledger names the placement functions it measures.
    # One of the two is a name in a table (which kernel helper belongs to which function). The
    # other IS resolved: the instrument looks the chokepoint up BY NAME to take its code object
    # for the branch measurement (sys.monitoring) - a door reached through a string, which is
    # what this table exists to make someone look at. It is held to that use by
    # test_the_reach_ledgers_instrument_takes_a_placement_functions_code_and_never_calls_it.
    'subscribe_place_order_direct': {
        (REACH, '<module>'): 2,
    },
}


def _sources() -> List[pathlib.Path]:
    files = sorted(REPO.glob('*.py'))
    for root in ROOTS:
        files.extend(sorted((REPO / root).rglob('*.py')))
    return files


def _scoped(tree: ast.AST) -> Iterator[Tuple[str, ast.AST]]:
    """Every node with the qualified name of the def / class that encloses it."""
    def walk(node: ast.AST, stack: Tuple[str, ...]) -> Iterator[Tuple[str, ast.AST]]:
        for child in ast.iter_child_nodes(node):
            scope = '.'.join(stack) or '<module>'
            yield scope, child
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                yield from walk(child, stack + (child.name,))
            else:
                yield from walk(child, stack)
    yield from walk(tree, ())


def _named_in(text: str) -> List[str]:
    """The doors a string names as a whole word: 'placeOrder', 'ib.placeOrder', 'placeOrder failed'."""
    return [door for door in DOORS
            if re.search(rf'(?<![A-Za-z0-9_]){re.escape(door)}(?![A-Za-z0-9_])', text)]


def _docstrings(tree: ast.AST) -> set:
    """The string that opens a module, a class or a function: prose about the code, never a value in it."""
    return {id(node.body[0].value) for node in ast.walk(tree)
            if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
            and node.body and isinstance(node.body[0], ast.Expr)
            and isinstance(node.body[0].value, ast.Constant) and isinstance(node.body[0].value.value, str)}


def _scan():
    references: Dict[str, collections.Counter] = {door: collections.Counter() for door in DOORS}
    definitions: Dict[str, List[Tuple[str, str]]] = {door: [] for door in DOORS}
    strings: Dict[str, collections.Counter] = {door: collections.Counter() for door in DOORS}
    for path in _sources():
        relative = str(path.relative_to(REPO))
        tree = ast.parse(path.read_text(), filename=relative)
        docstrings = _docstrings(tree)
        for scope, node in _scoped(tree):
            if isinstance(node, ast.Attribute) and node.attr in references:
                references[node.attr][(relative, scope)] += 1
            elif isinstance(node, ast.Name) and node.id in references:
                references[node.id][(relative, scope)] += 1
            elif isinstance(node, ast.alias) and (node.asname or node.name).split('.')[-1] in references:
                references[(node.asname or node.name).split('.')[-1]][(relative, scope)] += 1
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in definitions:
                definitions[node.name].append((relative, f'{scope}.{node.name}'.removeprefix('<module>.')))
            elif isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in docstrings:
                for door in _named_in(node.value):
                    strings[door][(relative, scope)] += 1
    return references, definitions, strings


_REFERENCES, _DEFINITIONS, _STRINGS = _scan()


@pytest.mark.parametrize('door', DOORS)
def test_every_reference_to_a_broker_door_is_a_known_one(door):
    """A new call site is a new path to the broker: it must be looked at, then listed."""
    found = dict(_REFERENCES[door])
    expected = REFERENCES[door]
    unknown = {site: count for site, count in found.items() if count > expected.get(site, 0)}
    gone = {site: count for site, count in expected.items() if found.get(site, 0) < count}
    assert not unknown, (
        f'new reference(s) to {door!r}: {unknown}. Every order and cancel goes through the '
        f'placement chokepoint and the known cancel sites; if this one is meant, it must carry '
        f'the same guarantees (ApprovedOrder token, account pin, structural check) and be added '
        f'to REFERENCES in {pathlib.Path(__file__).name}.')
    assert not gone, (
        f'{door!r} is no longer referenced at {gone}: the table in this file describes the '
        f'source, so update it (and check the door did not just move somewhere unlisted).')


@pytest.mark.parametrize('door', DOORS)
def test_a_door_is_defined_only_where_it_is_known_to_be(door):
    assert sorted(_DEFINITIONS[door]) == sorted(DEFINITIONS.get(door, [])), (
        f'a function named {door!r} is defined somewhere new: a second sink beside the chokepoint')


@pytest.mark.parametrize('door', DOORS)
def test_no_door_is_named_by_a_string(door):
    """``getattr(ib, 'placeOrder')`` and ``operator.attrgetter('ib.placeOrder')`` are call
    sites the attribute scan would not see: a door's name in a string, alone or inside a
    dotted path, is a reference too. The messages that mention one in prose are listed."""
    found = dict(_STRINGS[door])
    expected = MENTIONS.get(door, {})
    unknown = {site: count for site, count in found.items() if count > expected.get(site, 0)}
    gone = {site: count for site, count in expected.items() if found.get(site, 0) < count}
    assert not unknown, (
        f'{door!r} is named by a string in {unknown}: a door reached by name instead of by attribute '
        f'escapes the pin above. If it is a message for a person, add it to MENTIONS in '
        f'{pathlib.Path(__file__).name}.')
    assert not gone, f'{door!r} is no longer mentioned at {gone}: update MENTIONS'


@pytest.mark.parametrize('text,doors', [
    ('placeOrder', ['placeOrder']),
    ('ib.placeOrder', ['placeOrder']),
    ('client.ib.cancelOrder', ['cancelOrder']),
    ('refused: placeOrder was never called', ['placeOrder']),
    ('whatIfOrder failed', ['whatIfOrder']),
    ('whatIfOrderAsync', ['whatIfOrderAsync']),                     # not whatIfOrder: a whole word
    ('subscribe_place_order_direct', ['subscribe_place_order_direct']),
    ('subscribe_place_order, trade_result was None', ['subscribe_place_order']),
    ('place an order', []),
    ('replaceOrder', []),
    ('placeOrders', []),
    ('', []),
])
def test_a_door_is_named_by_a_string_when_it_stands_in_it_as_a_whole_word(text, doors):
    assert _named_in(text) == doors


def test_the_global_cancel_is_unreachable():
    """``reqGlobalCancel`` cancels every order of every client and account on the login.

    It is sent from ``Trader.red_button`` only, and nothing - no RPC endpoint,
    no CLI handler, no other method - refers to ``red_button``.
    """
    assert set(_REFERENCES['reqGlobalCancel']) == {(RUNTIME, 'Trader.red_button')}
    assert not _REFERENCES['red_button']
    assert not _STRINGS['red_button']


def test_the_chokepoint_has_exactly_one_way_out():
    """The sink places through ``client.subscribe_place_order`` and that is ``ib.placeOrder``'s only caller."""
    assert sum(_REFERENCES['placeOrder'].values()) == 1
    assert sum(_REFERENCES['subscribe_place_order'].values()) == 1
    assert sum(_REFERENCES['subscribe_place_order_direct'].values()) == 5
    assert sum(_REFERENCES['cancelOrder'].values()) == 3
    assert sum(_REFERENCES['whatIfOrderAsync'].values()) == 1


def test_the_reach_ledgers_instrument_takes_a_placement_functions_code_and_never_calls_it():
    """``scripts/execution_reach.py`` resolves each placement function by the name in its table -
    the chokepoint among them - so that it can count which branches a run of the model takes.
    That is a lookup of a door through a string (``MENTIONS`` above). What it may do with what
    it finds is held here: ONE function of the script looks a name up in a class's namespace,
    it hands back the CODE OBJECT of what it found and nothing else, and nothing in the script
    calls what that function returns. A second lookup, or a use of the function itself, fails
    this until someone has looked at it."""
    tree = ast.parse((REPO / REACH).read_text())
    lookups = [node for node in ast.walk(tree)
               if isinstance(node, ast.Subscript) and isinstance(node.value, ast.Call)
               and isinstance(node.value.func, ast.Name) and node.value.func.id == 'vars']
    assert len(lookups) == 1, 'a second lookup of a name in a namespace: look at what it reaches'
    resolvers = [node for node in ast.walk(tree)
                 if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                 and any(inner is lookups[0] for inner in ast.walk(node))]
    assert [node.name for node in resolvers] == ['_running']
    returns = [node for node in ast.walk(resolvers[0]) if isinstance(node, ast.Return)]
    assert len(returns) == 1
    handed_back = returns[0].value
    assert isinstance(handed_back, ast.Attribute) and handed_back.attr == '__code__', (
        'the resolver hands back something other than the code object of what it found')
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Call):
            called = node.func.func
            assert not (isinstance(called, ast.Name) and called.id == '_running'), 'what _running returns is called'
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in ('getattr', 'attrgetter'):
            named = [arg.value for arg in node.args[1:] if isinstance(arg, ast.Constant) and isinstance(arg.value, str)]
            assert not any(door in name for name in named for door in DOORS), (
                f'{REACH} reaches a door by a literal name: {named}')


def test_the_rpc_and_web_layers_hold_no_door_at_all():
    """trader/messaging and web/ forward to the Trader; neither touches the broker or the sink."""
    for door in DOORS:
        for (relative, scope) in _REFERENCES[door]:
            assert not relative.startswith(('trader/messaging/', 'web/')), (door, relative, scope)


def test_the_scan_covers_every_production_source_file():
    """A new top-level package would be a place to put a door the scan never opens."""
    try:
        listed = subprocess.run(['git', 'ls-files', '*.py'], cwd=REPO, capture_output=True,
                                text=True, timeout=30, check=True).stdout.split()
    except (OSError, subprocess.SubprocessError):
        pytest.skip('not a git checkout: the tracked-file list is unavailable')
    if not listed:
        pytest.skip('not a git checkout: the tracked-file list is unavailable')
    scanned = {str(path.relative_to(REPO)) for path in _sources()}
    production = {name for name in listed if not name.startswith('tests/')}
    assert production <= scanned, (
        f'tracked Python files outside the scanned roots: {sorted(production - scanned)} - '
        f'add their directory to ROOTS')
    assert len(scanned) > 200, 'the scan found almost nothing: every pin above would pass vacuously'
