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

That last sentence was not true of three more kinds of dead code, each of which NAMES and CALLS
``approve`` / ``set_risk_limits`` on the SDK handle and passed every rule (review of 2026-12-11):

* a ``match`` statement. ``case Holder(_mmr=Trader(approve=go)): go(pid)`` reads two attributes and there
  is no ``ast.Attribute`` in it: a class pattern keeps the names as plain strings;
* a frame. ``(n for n in ()).gi_frame.f_builtins['getattr']`` is ``getattr`` under attribute names that
  were on none of the listed surfaces, and the member it then asks for is a string;
* ``typing``, which was exempt from the import rule because it "can do nothing":
  ``typing.get_type_hints`` evaluates an annotation, and an annotation can be a string holding a call.

Looking for their neighbours found more of the same: ``os`` taken from a sibling module's namespace,
``DataFrame.eval``, a logging configuration that names what to call, a source-encoding declaration
that turns a comment into code, and - in the upkeep script - ``subprocess.run`` under another name.

So the rules that were lists of what is sharp are now joined by lists of EVERYTHING, which is what
"anything else fails" needs: the constructs the package is written in (no ``match``), every attribute
name each module spells (not only the ones on a surface), every name taken from ``typing``, every
string annotation, and every string that is exactly the name of a trading member or of a builtin.
The trees are parsed from the files' BYTES and no file may declare a source encoding: under
``# coding: unicode_escape`` a line that reads as a comment is code, and every rule here reads the
source. The same rules are applied to ``scripts/sleeve_upkeep.py``, which holds no SDK handle but
holds ``subprocess``. There the lists are not enough, because a command line is made of strings: an
edit that builds a ninth command only for a sleeve no drawn run has, out of strings the script already
holds, needs no name that is not listed. So the definitions that stand between a targets file and a
process are also held to the TEXT the rules were established for (section 10).
And because a rule nobody has ever seen fail is a rule nobody knows works,
``tests/test_rebalance_allowlist_evasions.py`` runs all of them against what was tried, written into a
scratch copy: each evasion must be refused by the rules named for it, and of the unmodified copy every
rule must say what it says of the package itself.

What this costs: a module that starts using an attribute name it did not use before (other than a
method of a plain value - ``.values()``, ``.upper()``) fails one rule until the name is added to its
list. That is the point of the list, and the failure says which word to add where.

What a static check on Python cannot do is prove: it reads names, not types. Two limits remain, and
they are these exactly:

* a call made through a name the MODULE already spells, on an object the rules cannot follow back to
  a connection, a store or the SDK, is not seen. Where such a name is sharp on something the module
  holds there is a rule about that thing itself: ``.append(`` on the DuckDB connection (which would
  write a table), ``.query(`` on the DataFrame the adapter holds (which evaluates its argument), a
  second ``.propose(`` or ``.record_fills(``;
* a member name assembled at run time (``'app' + 'rove'``) is not a string these rules can read. What
  could be done with it is closed one step earlier: there is nothing in the package that turns a
  string into an attribute or into code (``getattr`` asks for the literal ``'close'``, once; the
  function that configures logging - from a file that may name callables - is handed the logger's
  name and nothing else; the environment, which says where that file is, is never written).

The ports (``test_ports_cannot_express_a_trading_action``) and the fakes that raise on a trading call
are the other two layers.
"""
from __future__ import annotations

import ast
import builtins
import copy
import datetime as dt
import difflib
import json
import re
import tempfile
import tokenize
from functools import lru_cache
from pathlib import Path

import pytest
from hypothesis import given, settings, strategies as st

from test_sleeve_upkeep import upkeep

REPO = Path(__file__).resolve().parents[1]
PACKAGE = REPO / 'trader' / 'rebalance'          # test_rebalance_allowlist_evasions.py points these two
UPKEEP = REPO / 'scripts' / 'sleeve_upkeep.py'   # at scratch copies, and every rule here follows them
UPKEEP_KEY = 'scripts/sleeve_upkeep.py'          # the name the helpers below know the upkeep script by
GATEWAY = 'sdk_gateway.py'

# The package, whole. A new module (or a sub-package) is listed here - and in the tables below - or fails.
FILES = {'__init__.py', '__main__.py', 'fills.py', 'offline.py', 'plan.py', 'ports.py', 'propose.py',
         'render.py', 'sdk_gateway.py', 'splits.py', 'status.py', 'targets.py'}


def _modules() -> list[str]:
    """Every Python file under the package, sub-packages included, whether or not it is listed above."""
    return sorted(path.relative_to(PACKAGE).as_posix() for path in PACKAGE.rglob('*.py'))


def _path(name: str) -> Path:
    return UPKEEP if name == UPKEEP_KEY else PACKAGE / name


@lru_cache(maxsize=None)
def _tree(name: str) -> ast.Module:
    """The module as PYTHON reads it: from its bytes, so that a source-encoding declaration means here
    what it means to the interpreter (see `test_the_source_is_plain_utf8...`)."""
    return ast.parse(_path(name).read_bytes(), filename=name)


@lru_cache(maxsize=None)
def _parents(name: str) -> dict:
    return {child: parent for parent in ast.walk(_tree(name)) for child in ast.iter_child_nodes(parent)}


def _attribute_names(tree: ast.AST) -> set[str]:
    """Every attribute NAME a piece of code spells: `x.name` - and `case Cls(name=...)`, which reads the
    same attribute off its subject with no Attribute node at all (a class pattern keeps the names as
    plain strings)."""
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            found.add(node.attr)
        elif isinstance(node, ast.MatchClass):
            found |= set(node.kwd_attrs)
    return found


def _attributes(name: str) -> set[str]:
    return _attribute_names(_tree(name))


def _where(name: str, node: ast.AST) -> str:
    return f'{name if name == UPKEEP_KEY else "trader/rebalance/" + name}:{getattr(node, "lineno", "?")}'


# ---------------------------------------------------------------------------
# 1. The files
# ---------------------------------------------------------------------------

def test_the_package_is_exactly_these_files():
    found = {path.relative_to(PACKAGE).as_posix() for path in PACKAGE.rglob('*')
             if path.is_file() and '__pycache__' not in path.parts}
    assert found == FILES, (f'unlisted: {sorted(found - FILES)}; missing: {sorted(FILES - found)}. A new file '
                            f'is added to FILES and to every table in {Path(__file__).name} after review')


def _declared_encoding(path: Path) -> str:
    with open(path, 'rb') as source:
        return tokenize.detect_encoding(source.readline)[0]


def test_the_source_is_plain_utf8_so_that_what_these_rules_read_is_what_python_runs():
    """Every rule below reads the SOURCE. Under `# coding: unicode_escape` on the first line Python turns
    a `\\u000a` inside a comment into a line break, and what follows it into a statement: code that a
    reader of the text - a reviewer, or a parser handed the text - sees as a comment. The trees here are
    parsed from the file's bytes, as the interpreter parses them, and no module may declare an encoding
    at all."""
    for name in _modules():
        assert _declared_encoding(PACKAGE / name) == 'utf-8', (
            f'trader/rebalance/{name} declares a source encoding ({_declared_encoding(PACKAGE / name)})')


# ---------------------------------------------------------------------------
# 2. Imports (module level and function level, every module)
# ---------------------------------------------------------------------------

# 'module' = `import module`; 'module:name' = `from module import name`. Sibling modules are listed
# without names here; what may be taken from a sibling, from `typing` and from `__future__` is the
# business of the three rules after this one.
IMPORTS = {
    '__init__.py': {'trader.rebalance.fills', 'trader.rebalance.plan', 'trader.rebalance.ports',
                    'trader.rebalance.propose', 'trader.rebalance.status', 'trader.rebalance.targets'},
    '__main__.py': {'argparse', 'datetime', 'json', 'logging', 'os', 'sys',
                    'trader.rebalance.fills', 'trader.rebalance.offline', 'trader.rebalance.plan',
                    'trader.rebalance.ports', 'trader.rebalance.propose', 'trader.rebalance.render',
                    'trader.rebalance.sdk_gateway', 'trader.rebalance.status', 'trader.rebalance.targets',
                    'trader.trading.risk_gate:RiskLimits'},
    'fills.py': {'dataclasses:dataclass', 'dataclasses:field', 'datetime', 'deal', 'math', 'zoneinfo:ZoneInfo',
                 'pathlib:Path',                            # is the history database there? (never created by asking)
                 'trader.data.duckdb_store:DuckDBConnection',
                 'trader.rebalance.plan', 'trader.rebalance.ports', 'trader.rebalance.targets'},
    'offline.py': {'datetime', 'duckdb', 'math', 'pathlib:Path',
                   'trader.rebalance.plan', 'trader.rebalance.ports',
                   'trader.research.lowfreq.config:research_db_paths'},
    'plan.py': {'dataclasses:dataclass', 'dataclasses:field', 'datetime', 'exchange_calendars', 'math',
                'trader.common.logging_helper:setup_logging',
                'trader.rebalance.fills', 'trader.rebalance.ports', 'trader.rebalance.splits',
                'trader.rebalance.targets',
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
    # splits.py (decision 44): pure - a journaled fill in today's shares. The date rule is the one the
    # fundamentals use for a filing's share count (share_basis: standard library only, no I/O). Decimal
    # and Fraction: a fill a split applies to is counted exactly, each stored number read as the decimal
    # it is written as (45 x 7-for-5 is 63, not 62.99999999999999; 1.15 is 23 / 20).
    'splits.py': {'datetime', 'deal', 'decimal:Decimal', 'fractions:Fraction', 'math',
                  'trader.data.share_basis:split_factor_after', 'trader.rebalance.ports'},
    'status.py': {'dataclasses:dataclass', 'dataclasses:field', 'datetime',
                  'trader.rebalance.plan', 'trader.rebalance.ports', 'trader.rebalance.targets'},
    'targets.py': {'dataclasses:dataclass', 'dataclasses:field', 'datetime', 'decimal:Decimal',
                   'decimal:InvalidOperation', 'json', 'math', 'os', 'pathlib:Path', 're'},
}


def _imports(name: str) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(_tree(name)):
        if isinstance(node, ast.Import):
            for alias in node.names:
                # `import a.b` binds `a`, and `a.c.d` then reaches whatever else of `a` is loaded
                assert '.' not in alias.name, f'{_where(name, node)}: `import {alias.name}` (use `from`)'
            found |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, f'{_where(name, node)}: relative import'
            module = node.module or ''
            if module in ('typing', '__future__'):
                continue
            found |= {module} if module.startswith('trader.rebalance.') else {f'{module}:{alias.name}'
                                                                              for alias in node.names}
    return found


def _taken_from(name: str) -> dict[str, set[str]]:
    """module -> the names a `from module import ...` takes from it, anywhere in the file."""
    taken: dict[str, set[str]] = {}
    for node in ast.walk(_tree(name)):
        if isinstance(node, ast.ImportFrom):
            taken.setdefault(node.module or '', set()).update(alias.name for alias in node.names)
    return taken


@pytest.mark.parametrize('name', _modules())
def test_a_module_imports_exactly_what_is_listed_for_it(name):
    assert _imports(name) == IMPORTS.get(name, set()), f'trader/rebalance/{name}'


# What the package takes from `typing`: names for annotations. Not here, and so refused: get_type_hints
# and ForwardRef (they EVALUATE an annotation, and an annotation can be a string holding a call),
# runtime_checkable (it makes a Protocol something isinstance() and a `match` pattern will read
# attributes for), cast, TYPE_CHECKING, and `import typing` whole (not in IMPORTS).
TYPING = {'Any', 'Callable', 'Iterable', 'Mapping', 'Optional', 'Protocol', 'Sequence'}


def test_typing_is_imported_for_these_names_and_the_future_for_annotations_only():
    taken: set[str] = set()
    for name in _modules():
        mine = _taken_from(name)
        assert mine.get('typing', set()) <= TYPING, (
            f'trader/rebalance/{name}: from typing import {sorted(mine["typing"] - TYPING)}')
        assert mine.get('__future__', set()) <= {'annotations'}, f'trader/rebalance/{name}'
        taken |= mine.get('typing', set())
    assert taken == TYPING                                   # nothing listed that nobody takes


def _defined(name: str) -> set[str]:
    """The names a module itself defines at its top level: classes, functions and assignments - not the
    modules and names it imported, which are in its namespace as well."""
    defined: set[str] = set()
    for node in _tree(name).body:
        if isinstance(node, (ast.ClassDef, ast.FunctionDef)):
            defined.add(node.name)
        elif isinstance(node, ast.Assign):
            defined |= {target.id for target in node.targets if isinstance(target, ast.Name)}
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            defined.add(node.target.id)
    return defined


def test_what_is_taken_from_a_sibling_is_something_the_sibling_defines():
    """`from trader.rebalance.targets import os` is `os`, imported by a module that is not allowed it:
    a sibling's namespace holds everything the sibling imported."""
    for name in _modules():
        for module, names in _taken_from(name).items():
            if module.startswith('trader.rebalance.'):
                sibling = module.removeprefix('trader.rebalance.').replace('.', '/') + '.py'
                assert _path(sibling).is_file(), f'trader/rebalance/{name}: {module} is not a module of the package'
                assert names <= _defined(sibling), (
                    f'trader/rebalance/{name}: {sorted(names - _defined(sibling))} taken from {module}, which '
                    f'does not define it')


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
                       'trader.data.share_basis',          # split_factor_after: pure, the fundamentals' date rule
                       'trader.common.logging_helper',
                       'trader.research.lowfreq.config'}   # the offline dry run's bars database path


# One word the package is NOT allowed and that these lists leave out of what they compare: `deal.has`,
# on sdk_gateway.price_from_snapshot. The package spelled it there until the contract fix R-01
# (adbc7929) took the decorator off. It was a production defect, pinned as NEW-WP-16-1 in
# tests/test_rebalance_contracts.py: deal's purity markers replace sys.stdout, sys.stderr and
# socket.socket for the whole PROCESS while the decorated call runs, which is why the project's rule
# for contracts is `pre` / `ensure` / `safe` and never `has` or `pure`. These lists used to hold the
# word (`'deal': {'ensure', 'has'}` and `has` among the adapter's attribute names), so that an
# allowlist blessed what the rule forbids and taking the decorator off failed two rules here (and with
# them one case of the evasion bench, which expects the first to have nothing to say of the package).
# The word is now on neither list; the two rules that compare a list with the package leave exactly
# this spelling out of what they compare, so that they are green with the decorator and without it;
# and that it is not spelled at all is asserted in that file - by strict xfails while the decorator
# stood, by plain tests since it went, which was the one thing that changed. Nothing else is let
# through: `deal.pure`, `deal.has` in another module, or one more member of `deal`, fails here as before.
# (A second `deal.has` in the adapter ITSELF was let through by these two rules until the rule that
# follows them was added: PINNED_ON, below.)
SPELLED_AND_NOT_ALLOWED = {('sdk_gateway.py', 'deal', 'has')}       # (module, read off, the word)

# What the package reads off each module it imports whole.
MODULE_MEMBERS = {
    'argparse': {'ArgumentParser', 'ArgumentTypeError', 'Namespace'},
    'dataclasses': {'asdict'},
    'datetime': {'date', 'datetime', 'timedelta', 'timezone'},
    # not 'has' (nor 'pure'): deal.has() replaces socket.socket and sys.stdout for the whole process (R-01)
    'deal': {'ensure', 'pre', 'safe'},
    'duckdb': {'connect'},
    'exchange_calendars': {'get_calendar'},
    'json': {'JSONDecodeError', 'dumps', 'loads'},
    'logging': {'INFO', 'disable', 'root'},
    'math': {'floor', 'fsum', 'isfinite'},
    'os': {'environ'},
    're': {'compile'},
    'sys': {'exit', 'float_info', 'stderr', 'stdout'},
}


def _read_off_modules(name: str) -> dict[str, set[str]]:
    """module -> the members a file reads off it, for every module the file imports whole. A module is
    only ever read from: used as a value it has another name, and the lists are about names."""
    aliases = {alias.asname or alias.name: alias.name for node in ast.walk(_tree(name))
               if isinstance(node, ast.Import) for alias in node.names}
    used: dict[str, set[str]] = {}
    for node in ast.walk(_tree(name)):
        if isinstance(node, ast.Name) and node.id in aliases and isinstance(node.ctx, ast.Load):
            parent = _parents(name)[node]
            assert isinstance(parent, ast.Attribute) and parent.value is node, (
                f'{_where(name, node)}: module {aliases[node.id]} used as a value')
            used.setdefault(aliases[node.id], set()).add(parent.attr)
    return used


def test_an_imported_module_is_used_only_for_the_members_listed_and_is_never_handed_on():
    used: dict[str, set[str]] = {}
    for name in _modules():
        for module, members in _read_off_modules(name).items():
            pinned = {word for file, read_off, word in SPELLED_AND_NOT_ALLOWED if (file, read_off) == (name, module)}
            used.setdefault(module, set()).update(members - pinned)
    assert used == MODULE_MEMBERS


# The two rules that leave SPELLED_AND_NOT_ALLOWED out of what they compare are comparisons of SETS, and
# a set does not count: the word is dropped however often the module spells it, and under whatever name
# the module imports `deal`. So "nothing else is let through" was not true of a SECOND `deal.has` in the
# adapter: `import deal as _contracts` and `@_contracts.has()` on `_num` - which runs for every number of
# every order row and every receipt, so that the process's streams and socket class are swapped while
# the broker's evidence is read - passed both rules, and the scan in tests/test_rebalance_contracts.py
# with them, which looked for the literal name `deal` (verifier of the follow-up, 2026-12-14). What is
# left out of the lists is ONE spelling in ONE place - the function the defect was pinned on - and this
# rule holds it to that: at most once, spelled plainly, among the decorators of the function named
# here. ("At most": the decorator is gone since R-01, and this rule is as green as the other two.)
PINNED_ON = {('sdk_gateway.py', 'deal', 'has'): 'price_from_snapshot'}     # where the spelling left out may stand


def _read_off(name: str, module: str, word: str) -> list[ast.Attribute]:
    """Every place a file reads ``word`` off ``module``, under whatever name the file imports it."""
    names = {alias.asname or alias.name for node in ast.walk(_tree(name))
             if isinstance(node, ast.Import) for alias in node.names if alias.name == module}
    return [node for node in ast.walk(_tree(name))
            if isinstance(node, ast.Attribute) and node.attr == word
            and isinstance(node.value, ast.Name) and node.value.id in names]


def test_a_spelling_that_is_pinned_and_not_allowed_stands_once_where_it_is_pinned_and_nowhere_else():
    assert set(PINNED_ON) == SPELLED_AND_NOT_ALLOWED
    for (name, module, word), function in PINNED_ON.items():
        found = _read_off(name, module, word)
        assert len(found) <= 1, (
            f'trader/rebalance/{name} spells `{module}.{word}` {len(found)} times (lines '
            f'{", ".join(str(node.lineno) for node in found)}): the one on `{function}` is a pinned defect, '
            f'and no list allows another')
        decorators = [inner for definition in ast.walk(_tree(name))
                      if isinstance(definition, ast.FunctionDef) and definition.name == function
                      for decorator in definition.decorator_list for inner in ast.walk(decorator)]
        for node in found:
            assert node.value.id == module, (
                f'{_where(name, node)}: `{module}.{word}` spelled through another name for the module '
                f'(`{node.value.id}.{word}`)')
            assert any(node is inner for inner in decorators), (
                f'{_where(name, node)}: `{module}.{word}` is pinned as a decorator of `{function}`, not here')


# ---------------------------------------------------------------------------
# 2b. The constructs the package is written in
# ---------------------------------------------------------------------------

# Every kind of statement and expression in the package (operators and load / store marks aside).
# What is not here is refused until someone lists it: `match` above all - a class pattern reads
# attributes by name and none of the rules below would see them - and with it `async` / `await` /
# `yield` (a coroutine and a generator each carry a frame), `with`, `del`, `global`, the walrus.
SYNTAX = {'AnnAssign', 'Assign', 'Attribute', 'AugAssign', 'BinOp', 'BoolOp', 'Call', 'ClassDef', 'Compare',
          'Constant', 'Continue', 'Dict', 'DictComp', 'ExceptHandler', 'Expr', 'For', 'FormattedValue',
          'FunctionDef', 'GeneratorExp', 'If', 'IfExp', 'Import', 'ImportFrom', 'JoinedStr', 'Lambda', 'List',
          'ListComp', 'Module', 'Name', 'Pass', 'Raise', 'Return', 'Set', 'SetComp', 'Slice', 'Subscript', 'Try',
          'Tuple', 'UnaryOp', 'While', 'alias', 'arg', 'arguments', 'comprehension', 'keyword'}
_SYMBOLS = (ast.operator, ast.unaryop, ast.cmpop, ast.boolop, ast.expr_context)


def _constructs(tree: ast.AST) -> set[str]:
    return {type(node).__name__ for node in ast.walk(tree) if not isinstance(node, _SYMBOLS)}


def test_the_package_is_written_in_the_listed_constructs_and_no_others():
    used: set[str] = set()
    for name in _modules():
        mine = _constructs(_tree(name))
        assert mine <= SYNTAX, (f'trader/rebalance/{name}: {sorted(mine - SYNTAX)} - a construct the package has '
                                f'never used; it is listed in SYNTAX only after a look at what it can reach')
        used |= mine
    assert used == SYNTAX                                    # nothing listed that the package does not use
    assert not {'Match', 'MatchClass', 'MatchAs', 'MatchMapping', 'Await', 'AsyncFunctionDef', 'Yield',
                'YieldFrom'} & SYNTAX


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


# The ten members of trader.sdk.MMR the adapter uses, the three store methods, and the container read.
# (`positions` was the eleventh until the fix of BUG-18: the IB book is read from `execution_snapshot`,
# which says whether its position read was complete.)
SDK_MEMBERS = {'connect', 'close', '_container', '_proposal_store', '_get_portfolio_state',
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
    'splits.py': {'get'},                           # a stored split row's field, a dict's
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
# 3b. Every attribute name, not only the ones that are on a surface
# ---------------------------------------------------------------------------

# The rule above knows the names that are sharp on the SDK. `gi_frame` and `f_builtins` are sharp and
# were on no surface: `(n for n in ()).gi_frame.f_builtins['getattr']` is getattr. `eval` is sharp on
# the DataFrame the adapter holds (`df.eval('@self._mmr.approve(1)')` runs the call) and `system` on
# `os`. A list of sharp names is never finished, so this is the list of ALL of them: per module, every
# attribute name it spells. Two kinds are left to other rules - dunders (rule 5 lists them) and the
# public methods of plain values, which any module may call on a dict, a list, a string, a number or a
# date (`.values()`, `.upper()`, `.isoformat()`): where one of those is also sharp somewhere (`get` on
# the SDK, `replace` on a path, `close` on a generator) the per-module list of that surface has it.
ATTRIBUTES = {
    '__main__.py': {'ArgumentParser', 'ArgumentTypeError', 'INFO', 'Namespace', 'account_net_liquidation',
                    'add_argument', 'add_parser', 'add_subparsers', 'as_of', 'band_pct', 'bars_db', 'cmd',
                    'code', 'complete', 'config', 'connect', 'disable', 'dry_run', 'dumps', 'environ', 'error',
                    'exit', 'json', 'load', 'manager', 'max_position_size_pct', 'message', 'offline',
                    'parse_args', 'prices_as_of', 'proposal_ids', 'root', 'sells_only', 'sleeve', 'sleeve_option',
                    'stderr', 'stdout', 'targets', 'targets_dir', 'targets_file'},
    'fills.py': {'_exists', 'account_confirmed', 'action', 'broker_status', 'code', 'commission', 'complete',
                 'cum_qty', 'datetime', 'db', 'duckdb_path', 'ensure', 'exec_id', 'execute', 'execute_atomic',
                 'execution_evidence', 'executions', 'expanduser', 'fetchall', 'fetchone', 'fill_quantity_known',
                 'filled', 'fills', 'get_instance', 'history_complete', 'id', 'identity_ambiguous', 'is_file',
                 'isfinite', 'matched', 'message', 'metadata', 'observed_at', 'order_id',
                 'order_ids', 'orders', 'orders_complete', 'price', 'proposal_id', 'proposals_in_group',
                 'proposals_without_order_ids', 'quantity', 'receipt_only_orders', 'receipts_available',
                 'record_fills', 'recorded_at', 'replay_scope', 'shares', 'sleeve', 'sleeve_fills', 'sleeve_holdings',
                 'status', 'stock_positions', 'symbol', 'terminal', 'ticker', 'timedelta', 'timezone',
                 'total_quantity', 'trade_date', 'unfilled', 'unfilled_proposal_ids', 'unjournaled', 'warnings',
                 'working'},
    'offline.py': {'_closes', '_load_closes', 'bars_db', 'close', 'closed', 'connect', 'execute', 'expanduser',
                   'fetchall', 'is_file', 'isfinite', 'prices_as_of'},
    # plan.py reads the journal's ROWS (`sleeve_fills`) and the split history (`splits_for`) since
    # decision 44 - it no longer asks for the sums (`sleeve_holdings`). `datetime` / `timezone`: now, in UTC.
    # `order_ids` (BUG-390): read off a ProposalRecord in sleeve_state, to NAME the EXECUTED proposals that
    # carry none in a warning. A field of the port's own frozen record, as in fills.py; nothing is called on it.
    'plan.py': {'action', 'as_of', 'capital_usd', 'code', 'datetime', 'delta', 'floor', 'get_calendar',
                'held_before', 'holdings', 'ib_positions', 'id', 'isfinite', 'limit_flag', 'max_position_size_pct',
                'max_position_usd', 'message', 'net_liquidation', 'notional', 'open_proposals', 'order_ids',
                'orders', 'price', 'price_many', 'proposals_in_group', 'quantity', 'refusal_reason',
                'sessions_in_range',
                'shares_after', 'sleeve', 'sleeve_fills', 'splits_for', 'status', 'stock_positions', 'symbol',
                'ticker', 'timedelta', 'timezone', 'unevaluable_reason', 'warning', 'warnings', 'weights'},
    'ports.py': {'datetime', 'status'},
    'propose.py': {'action', 'as_of', 'capital_usd', 'class_name', 'ensure_group', 'error', 'family', 'group',
                   'held_before', 'id', 'limit_flag', 'module', 'orders', 'orders_total', 'params', 'path',
                   'price', 'proposal_ids', 'proposals_in_group', 'propose', 'quantity', 'sleeve', 'source',
                   'source_sha256', 'status', 'strategy', 'symbol', 'target_shares', 'target_weight'},
    'render.py': {'action', 'as_of', 'asdict', 'broker_snapshot_complete', 'broker_status', 'buys',
                  'capital_usd', 'cash_after', 'cash_before', 'complete', 'delta', 'drift_shares', 'dry_run',
                  'error', 'evidence_observed_at', 'exec_id', 'family', 'filled', 'gross_drift_value',
                  'gross_exposure_after', 'group', 'held_before', 'holdings', 'holdings_after', 'ib_positions',
                  'id', 'inserted', 'limit_flag', 'limit_flags', 'market_value', 'matched', 'matched_by_symbol',
                  'notional', 'open_proposals', 'order_id', 'orders', 'orders_total', 'path', 'price', 'prices',
                  'proposal_id', 'proposal_ids', 'proposals_without_order_ids', 'quantity', 'reason',
                  'replay_scope', 'sells', 'shares', 'skipped', 'sleeve', 'source', 'source_sha256', 'status',
                  'strategy', 'symbol', 'target_shares', 'target_weight', 'targets', 'targets_path', 'ticker',
                  'total_quantity', 'trade_date', 'turnover_notional', 'unfilled', 'unfilled_proposals',
                  'unjournaled', 'value', 'warnings', 'weight_sum', 'weights', 'working'},
    # `secType`, `localSymbol` and `symbol` are read off the ib_async contract of a position row of the
    # execution snapshot (what the row is, and its ticker as MMR.positions() spelt it).
    'sdk_gateway.py': {'_configured_path', '_connected', '_container', '_duckdb_path', '_get_portfolio_state',
                       '_group_store', '_history_duckdb_path', 'splits_for',
                       '_mmr', '_proposal_store', '_read_snapshot', 'action', 'close', 'config', 'connect',
                       'create_group', 'created_at', 'cum_qty', 'datetime', 'ensure', 'exec_id',
                       'execution_snapshot', 'float_info', 'get_group', 'group', 'holdings', 'id', 'isfinite',
                       'list_fills', 'localSymbol', 'metadata', 'net_liquidation', 'net_liquidation_evaluable', 'order_id',
                       'order_ids', 'propose', 'quantity', 'query', 'record', 'result', 'secType', 'snap',
                       'snapshot', 'snapshots_by_symbol', 'source', 'status', 'symbol', 'timezone', 'warning'},
    # splits.py: the fields of a journal row, and what a `deal` contract reads off its arguments
    'splits.py': {'datetime', 'ensure', 'fsum', 'isfinite', 'pre', 'quantity', 'result', 'rows', 'safe', 'splits',
                  'through', 'ticker', 'trade_date'},
    'status.py': {'capital_usd', 'drift_shares', 'holdings', 'open_proposals', 'price', 'shares', 'sleeve',
                  'target_shares', 'value', 'warnings', 'weights'},
    'targets.py': {'JSONDecodeError', 'as_of', 'compile', 'datetime', 'environ', 'expanduser', 'fsum', 'glob',
                   'home', 'is_dir', 'is_file', 'isfinite', 'loads', 'match', 'pattern', 'read_text', 'sleeve',
                   'stem', 'timezone', 'weights'},
}


@lru_cache(maxsize=None)
def _plain_values() -> frozenset[str]:
    """Public members of the plain values the package handles - less `format` and `format_map`, which
    read the attributes a STRING names (`'{0._mmr}'.format(gateway)`)."""
    from decimal import Decimal
    kinds = (dict, list, set, frozenset, tuple, str, bytes, int, float, dt.datetime, dt.date, dt.time, dt.timedelta,
             dt.timezone, Decimal)
    return frozenset(member for kind in kinds for member in dir(kind)
                     if not member.startswith('_')) - {'format', 'format_map'}


def _is_dunder(name: str) -> bool:
    return name.startswith('__') and name.endswith('__')


def _listed_kind(names: set[str]) -> set[str]:
    """The attribute names the tables of this section list: all but dunders and plain-value methods."""
    return {name for name in names if not _is_dunder(name) and name not in _plain_values()}


@pytest.mark.parametrize('name', _modules())
def test_a_module_spells_exactly_the_attribute_names_listed_for_it(name):
    found, listed = _listed_kind(_attributes(name)), ATTRIBUTES.get(name, set())
    found -= {word for file, _, word in SPELLED_AND_NOT_ALLOWED if file == name}      # left out, not listed: see above
    assert found == listed, (
        f'trader/rebalance/{name}: not listed {sorted(found - listed)}; listed but no longer used '
        f'{sorted(listed - found)}. A name new to a module is added to ATTRIBUTES after a look at what it is '
        f'read off - and to the list of the surface it is sharp on, if the rule for that surface asks')
    sharp = {'eval', 'exec', 'pipe', 'apply', 'system', 'popen', 'gi_frame', 'f_builtins', 'f_globals', 'modules',
             'format', 'format_map', 'approve', 'set_risk_limits'}
    assert not sharp & (listed | _plain_values())    # the guard on the guard: none is listed, none is "plain"


# A frame hands out its builtins and its globals, a traceback its frame, a generator and a coroutine
# theirs, a code object its constants. Per module: the names it spells that are ALSO members of one of
# those (the comment says what each is here). The surface is read off the real types.
INTROSPECTION_NAMES = {
    'fills.py': {'replace'},                # datetime.replace(tzinfo=...)
    'offline.py': {'close'},                # the read-only bars connection
    'sdk_gateway.py': {'close', 'replace'},  # SdkGateway.close / MMR.close; datetime.replace(tzinfo=...)
}


@lru_cache(maxsize=None)
def _introspection_surface() -> frozenset[str]:
    import types
    kinds = (types.FrameType, types.TracebackType, types.CodeType, types.GeneratorType, types.CoroutineType,
             types.AsyncGeneratorType, types.FunctionType, types.MethodType, types.BuiltinFunctionType,
             types.ModuleType, type)
    surface = frozenset(member for kind in kinds for member in dir(kind) if not _is_dunder(member))
    assert {'gi_frame', 'cr_frame', 'ag_frame', 'tb_frame', 'f_builtins', 'f_globals', 'f_locals', 'f_back',
            'co_consts', 'mro'} <= surface                           # the guard on the guard
    return surface


@pytest.mark.parametrize('name', _modules())
def test_a_module_names_no_member_of_a_frame_a_traceback_a_generator_or_a_code_object(name):
    assert _attributes(name) & _introspection_surface() == INTROSPECTION_NAMES.get(name, set()), (
        f'trader/rebalance/{name}')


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
            # `case Holder(_mmr=handle)` reads it too, off whatever is being matched
            assert not (isinstance(node, ast.MatchClass) and '_mmr' in node.kwd_attrs), (
                f'{_where(name, node)}: the SDK handle read by a class pattern')


def test_private_members_are_read_only_off_self_except_the_four_sdk_ones():
    for name in _modules():
        foreign = {node.attr for node in ast.walk(_tree(name))
                   if isinstance(node, ast.Attribute) and node.attr.startswith('_') and not node.attr.startswith('__')
                   and not (isinstance(node.value, ast.Name) and node.value.id in ('self', 'cls'))}
        expected = {'_container', '_proposal_store', '_get_portfolio_state', '_group_store'} if name == GATEWAY else set()
        assert foreign == expected, f'trader/rebalance/{name}'


def test_the_adapter_uses_exactly_nine_members_of_the_sdk_it_holds_and_never_hands_it_on():
    parents, used = _parents(GATEWAY), []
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
        used.append(parent.attr)
    assert stores == 1
    # each of the nine in ONE place: a second `self._mmr.propose(` is a second way to create a proposal
    assert sorted(used) == sorted(SDK_MEMBERS - {'connect'})
    # ... and off nothing but the handle: `mmr._proposal_store()` on a parameter called `mmr` is the
    # same store, reached without the name the rules follow
    elsewhere = [_where(GATEWAY, node) for node in ast.walk(_tree(GATEWAY))
                 if isinstance(node, ast.Attribute) and node.attr in SDK_MEMBERS - {'connect'}
                 and not _is_self_attribute(node.value, '_mmr')]
    assert elsewhere == [], f'members of the SDK read off something that is not self._mmr: {elsewhere}'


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


def test_the_three_store_methods_are_called_on_a_store_and_on_nothing_else():
    """The rule above follows a store forward to what is called on it. This one goes back from the name:
    `query` is also what a pandas DataFrame calls its expression evaluator, the adapter holds a DataFrame
    (the IB book), and `df.query('@self._mmr.approve(1)')` RUNS that call - through a name the adapter
    is allowed. Each of the three is read once, off the local name its store was bound to."""
    parents = _parents(GATEWAY)
    for member, accessor in (('query', '_proposal_store'), ('get_group', '_group_store'),
                             ('create_group', '_group_store')):
        reads = [node for node in ast.walk(_tree(GATEWAY)) if isinstance(node, ast.Attribute) and node.attr == member]
        assert len(reads) == 1, f'{member} is read {len(reads)} times in the adapter'
        (read,) = reads
        assert isinstance(read.value, ast.Name), f'{_where(GATEWAY, read)}: {member} read off an expression'
        bound = [node for node in ast.walk(_enclosing_function(GATEWAY, read)) if isinstance(node, ast.Assign)
                 and [ast.unparse(target) for target in node.targets] == [read.value.id]]
        assert [ast.unparse(node.value) for node in bound] == [f'self._mmr.{accessor}()'], (
            f'{_where(GATEWAY, read)}: {member} called on something that is not the store')
        assert isinstance(parents[read], ast.Call) and parents[read].func is read


# The two writes the ports can express (a PENDING proposal with its group, and the journal), and the
# adapter's ends of them: every call, in the whole package. A second call site is a second way to create
# a proposal or to write an inventory row - `gateway.record_fills(...)` typed into the planner would
# pass every rule about names, because the package owns the name.
WRITES = {
    'propose': ['propose.py: proposer.propose', 'sdk_gateway.py: self._mmr.propose'],
    'ensure_group': ['propose.py: proposer.ensure_group'],
    'create_group': ['sdk_gateway.py: gs.create_group'],
    'record_fills': ['fills.py: gateway.record_fills'],
    'record': ['sdk_gateway.py: SleeveFillsStore(self._duckdb_path()).record'],
}


def test_each_write_the_package_can_make_is_made_from_one_place():
    for member, expected in WRITES.items():
        reads = sorted(f'{name}: {ast.unparse(node)}' for name in _modules() for node in ast.walk(_tree(name))
                       if isinstance(node, ast.Attribute) and node.attr == member)
        assert reads == expected, member
    # ... and the journal is written by `reconcile` unless it is a dry run, nowhere else
    (write,) = [node for node in ast.walk(_tree('fills.py'))
                if isinstance(node, ast.Call) and ast.unparse(node.func) == 'gateway.record_fills']
    assert _enclosing_function('fills.py', write).name == 'reconcile_sleeve'
    assert ast.unparse(_parents('fills.py')[write]) == '0 if dry_run else gateway.record_fills(match.fills)'


def test_the_container_is_read_for_two_things_the_journals_path_and_the_history_databases():
    """One read of the container, in one helper, asked for exactly two keys written out where they are
    asked: where the journal lives (`duckdb_path`) and where the split history lives
    (`history_duckdb_path`, decision 44). `risk_limits`, or a key held in a variable, is neither."""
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
    assert isinstance(lookup, ast.Call) and ast.unparse(lookup.args[0]) == 'key'
    helper = _enclosing_function(GATEWAY, reads[0])
    assert helper.name == '_configured_path' and [argument.arg for argument in helper.args.args] == ['self', 'key']
    asked = [node for node in ast.walk(_tree(GATEWAY)) if isinstance(node, ast.Attribute)
             and node.attr == '_configured_path']
    assert sorted(ast.unparse(parents[node]) for node in asked) == [
        "self._configured_path('duckdb_path')", "self._configured_path('history_duckdb_path')"]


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


# Whatever turns a string into an attribute - a `getattr` recovered from somewhere, a class pattern,
# operator.methodcaller, a mapping of members - has to be HANDED the member's name. Per module: the
# strings it holds that are exactly the name of a member of the trading surface, of the SDK handle, or
# of a builtin (the comment says what each is here).
SHARP_STRINGS = {
    '__main__.py': {'close',                        # getattr(gateway, 'close', None): rule above
                    'propose', 'reconcile', 'status'},   # the names of three of its own commands
    # a key of the block `approve` stores as metadata['submission_outcome']: its `reduction` carries
    # `status`, `quantity` and `order_ids` (fills.submitted_reduction reads it with dict.get)
    'fills.py': {'status'},
    'render.py': {'id', 'orders', 'status'},        # keys of the JSON it prints
    # keys of the execution snapshot ('close': of a quote; 'positions': its position rows - the SDK
    # member of that name is no longer used, see SDK_MEMBERS)
    'sdk_gateway.py': {'account', 'close', 'orders', 'positions', 'status'},
    'targets.py': {'id'},                           # a key of the targets file's `strategy`
}


@pytest.mark.parametrize('name', _modules())
def test_the_strings_a_module_holds_that_name_a_trading_member_or_a_builtin_are_the_listed_ones(name):
    sharp = _trading_surface() | {'_mmr'} | set(dir(builtins))
    assert {'approve', 'set_risk_limits', 'cancel_all', 'getattr', 'eval', '__import__'} <= sharp
    held = {text for _, text in _strings(name) if text in sharp}
    assert held == SHARP_STRINGS.get(name, set()), f'trader/rebalance/{name}'


def _annotation_strings(tree: ast.AST) -> set[str]:
    """Every string inside a type annotation: of a parameter, a return value, or a variable."""
    found: set[str] = set()
    for node in ast.walk(tree):
        notes: list = []
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            arguments = node.args
            notes = [a.annotation for a in (*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs,
                                            arguments.vararg, arguments.kwarg) if a is not None]
            notes.append(node.returns)
        elif isinstance(node, ast.AnnAssign):
            notes = [node.annotation]
        for note in notes:
            if note is not None:
                found |= {part.value for part in ast.walk(note)
                          if isinstance(part, ast.Constant) and isinstance(part.value, str)}
    return found


def _has_annotations(tree: ast.AST) -> bool:
    return any(isinstance(node, ast.AnnAssign)
               or (isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                   and (node.returns is not None or any(a.annotation is not None for a in ast.walk(node.args)
                                                        if isinstance(a, ast.arg))))
               for node in ast.walk(tree))


def test_an_annotation_is_never_evaluated_and_only_one_of_them_is_a_string():
    """An annotation is an expression. Under `from __future__ import annotations` it is never evaluated
    when the module is imported - so nothing written in one runs - and the only thing that evaluates
    one later is `typing` (get_type_hints, ForwardRef), refused above. A STRING annotation is code the
    other rules do not read at all: the one there is, is a class naming itself."""
    for name in _modules():
        if _has_annotations(_tree(name)):
            assert _taken_from(name).get('__future__') == {'annotations'}, (
                f'trader/rebalance/{name}: annotations without `from __future__ import annotations` are '
                f'evaluated when the module is imported')
        expected = {'SdkGateway'} if name == GATEWAY else set()      # def connect(cls, ...) -> 'SdkGateway'
        assert _annotation_strings(_tree(name)) == expected, f'trader/rebalance/{name}'


def test_the_logger_is_asked_for_by_name_and_nothing_else_is_handed_to_what_configures_logging():
    """`setup_logging(default_path=...)` loads a logging configuration from a YAML file, and a logging
    configuration names the callables that build its handlers (`'()': 'subprocess.Popen'`): one file
    anywhere and one call are a command. The package asks for its logger by name. Where that function
    then looks for its file is the environment's to say (LOG_CFG) - the next rule."""
    calls = []
    for name in _modules():
        for node in ast.walk(_tree(name)):
            if isinstance(node, ast.Name) and node.id == 'setup_logging' and isinstance(node.ctx, ast.Load):
                call = _parents(name)[node]
                assert isinstance(call, ast.Call) and call.func is node, (
                    f'{_where(name, node)}: setup_logging used as a value (aliased or handed on)')
                calls.append(f'{name}: {ast.unparse(call)}')
    assert sorted(calls) == ["plan.py: setup_logging(module_name='rebalance')",
                             "sdk_gateway.py: setup_logging(module_name='rebalance')"]


def _environment_reads(name: str) -> list[str]:
    """Every use of `<os>.environ` in a file, as the expression that consumes it."""
    parents, uses = _parents(name), []
    for node in ast.walk(_tree(name)):
        if isinstance(node, ast.Attribute) and node.attr == 'environ':
            user = parents[node]
            while isinstance(user, ast.Attribute):          # os.environ.get -> the call of it
                user = parents[user]
            uses.append(ast.unparse(user))
    return sorted(uses)


def test_the_environment_is_read_for_two_variables_and_never_written():
    """An environment variable is a setting like any other: LOG_CFG names the logging configuration
    (above), TRADER_CONFIG the trader.yaml the limits are read from, and the process's environment is
    what its children would inherit. `os.environ[...] = ...` assigns one through a member the package
    is allowed (`environ`); so what is done with it is listed, whole."""
    uses = {name: _environment_reads(name) for name in _modules() if _environment_reads(name)}
    assert uses == {'__main__.py': ["_os.environ.get('MMR_REBALANCE_DEBUG')"],
                    'targets.py': ["os.environ.get('MMR_TARGETS_DIR')"]}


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

TABLES = {'sleeve_fills', 'duckdb_tables', 'pit_daily_bars',
          'corporate_splits'}        # the split history, in the history database: read, never written (decision 44)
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


def test_the_sql_the_package_holds_reads_four_tables_and_writes_one():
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
    # fills.py: table-exists probe, schema, dedupe probe, insert, holdings, list, the splits of the
    # journaled tickers. offline.py: the closes.
    assert executed == {'fills.py': 7, 'offline.py': 1}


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
    assert callbacks == ['_insert', '_read', '_read', '_read', 'self._exists']      # the third read: the splits
    handed = [node for node in ast.walk(_tree('fills.py'))
              if isinstance(node, ast.FunctionDef) and node.name in ('_exists', '_insert', '_read')]
    assert len(handed) == 5 and all([argument.arg for argument in node.args.args] == ['conn'] for node in handed)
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
    # the journal's store and the split history's: each handed its own database's path
    assert wrapped == ['DuckDBConnection.get_instance(duckdb_path)'] * 2


# ---------------------------------------------------------------------------
# 7. Files: targets are read; nothing is written, renamed or removed
# ---------------------------------------------------------------------------

# A file is another way to change what trades: trader.yaml carries the risk limits, the trading
# filter's YAML is reloaded live, strategy_runtime.yaml deploys a strategy. Per module, the names it
# uses that are ALSO members of pathlib.Path (the comment says what each is here).
PATH_MEMBERS = {
    '__main__.py': {'root'},                             # logging.root
    'fills.py': {'replace',                              # datetime.replace(tzinfo=...)
                 'expanduser', 'is_file'},               # is the history database there? (SplitHistoryStore)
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

_SLEEVES = ['paper_s2p', 'alpha', 'beta', 's2p_live', 'x9']
_sleeve_names = st.lists(st.sampled_from(_SLEEVES), unique=True, max_size=4)
_sessions = st.dates(min_value=dt.date(2026, 1, 1), max_value=dt.date(2027, 12, 31))
# What a sleeve's newest decision says, PER SLEEVE: until 2026-12-11 every sleeve of an example was
# written the same capital, candidate and parameters, so a job that sized every sleeve's decision from
# the first sleeve's file passed. Each sleeve's capital is drawn from its own band, a factor of two
# from its neighbours': whichever digits the job keeps (six, today: BUG-60), a capital belongs to one
# sleeve and no other.
_CAPITAL_BANDS = [(10_000, 20_000), (40_000, 80_000), (160_000, 320_000), (640_000, 1_280_000), (2_560_000, 5_120_000)]
_decision = st.tuples(st.sampled_from([('equity', 's2p_top_quintile'), ('equity', 'momentum_12_1'), ('fx', 'carry')]),
                      st.sampled_from([{}, {'quantile': 0.2}, {'quantile': 0.1, 'buffer': 3}, {'lookback': 12}]))
_decisions = st.tuples(*[st.tuples(st.one_of(st.integers(low, high), st.floats(low, high, allow_nan=False)), _decision)
                         for low, high in _CAPITAL_BANDS])


def _argument(argv, flag: str) -> str:
    assert list(argv).count(flag) == 1, (flag, argv)
    return argv[list(argv).index(flag) + 1]


@settings(max_examples=150, deadline=None)
@given(session=_sessions, sleeves=_sleeve_names, first_of_month=st.booleans(), skip_bars=st.booleans(),
       days_late=st.integers(0, 6), decided=st.sets(st.sampled_from(_SLEEVES)),
       planned=st.sets(st.sampled_from(_SLEEVES)), decisions=_decisions)
def test_every_command_of_every_upkeep_run_is_one_of_the_eight_and_is_about_its_own_sleeve(
        session, sleeves, first_of_month, skip_bars, days_late, decided, planned, decisions):
    """For ALL sessions, sleeve sets, month starts, later sessions that try a month's decision again,
    already-written decisions and dry runs, and capitals, candidates and parameters that differ from
    sleeve to sleeve."""
    own = {sleeve: decisions[_SLEEVES.index(sleeve)] for sleeve in sleeves}
    earlier = session - dt.timedelta(days=days_late)
    retry_for = None if first_of_month or not days_late or earlier.month != session.month else earlier
    day = (retry_for or session).isoformat()                 # what the monthly steps are for
    with tempfile.TemporaryDirectory() as tmp:
        targets_dir = Path(tmp)
        for sleeve in sleeves:
            capital, ((family, candidate), params) = own[sleeve]
            folder = targets_dir / sleeve
            folder.mkdir()
            document = {'schema': 'mmr.targets.v1', 'sleeve': sleeve, 'as_of': '2025-12-01', 'capital_usd': capital,
                        'strategy': {'family': family, 'id': candidate, 'params': params}, 'weights': {'AAPL': 0.5}}
            (folder / '2025-12-01.json').write_text(json.dumps(document), encoding='utf-8')
            if sleeve in decided:
                (folder / f'{day}.json').write_text(json.dumps(document), encoding='utf-8')
        reports = targets_dir / 'reports'
        reports.mkdir()
        for sleeve in planned:
            (reports / f'sleeve_{sleeve}_{day}_plan.txt').write_text('saved', encoding='utf-8')
        steps = upkeep.plan_steps(session, sleeves, targets_dir, first_of_month=first_of_month, retry_for=retry_for,
                                  python='python3', reports_dir=reports, skip_bars=skip_bars)
    for step in steps:
        assert step.argv[0] == 'python3' and all(isinstance(part, str) for part in step.argv)
        assert step.name in COMMANDS, step
        assert re.fullmatch(COMMANDS[step.name], ' '.join(step.argv[1:])), step.argv
        assert step.sleeve in ('', *sleeves)
        # a step filed under a sleeve is a command about THAT sleeve, and a shared step names none
        if step.sleeve:
            assert _argument(step.argv, '--sleeve') == step.sleeve, step
        else:
            assert '--sleeve' not in step.argv, step
    assert {step.name for step in steps} <= ({'reconcile', 'track', 'fundamentals', 'targets', 'plan'}
                                             if skip_bars else set(COMMANDS))
    words = {part for step in steps for part in step.argv}
    assert not words & {'propose', 'approve', 'reject', 'buy', 'sell', 'close', 'cancel', 'cancel-all', 'to-market',
                        'resize-positions', 'protect', 'deploy', 'enable', 'rebuild', '--overwrite', '--yes'}
    # every sleeve's books are kept once, in the order given; a decision is written for the sleeves that
    # are due - once each - from the sleeve's OWN newest file, and its dry run is saved under its own name;
    # a later session also makes the dry run that is missing beside a decision
    due = [sleeve for sleeve in sleeves if (first_of_month or retry_for) and sleeve not in decided]
    dry_runs = [sleeve for sleeve in sleeves if sleeve in due or (retry_for and sleeve not in planned)]
    for name, expected in (('reconcile', list(sleeves)), ('track', list(sleeves)), ('targets', due), ('plan', dry_runs)):
        assert [step.sleeve for step in steps if step.name == name] == expected, name
    for step in steps:
        if step.name == 'targets':
            capital, ((family, candidate), params) = own[step.sleeve]
            assert step.argv[4] == f'{family}/{candidate}', step
            assert abs(float(_argument(step.argv, '--capital')) - capital) <= 1e-5 * capital, step
            assert _argument(step.argv, '--as-of') == day
            if params:
                assert json.loads(_argument(step.argv, '--params')) == params, step
            else:
                assert '--params' not in step.argv, step
        if step.name == 'plan':
            assert step.save_output_to.name == f'sleeve_{step.sleeve}_{day}_plan.txt', step
        else:
            assert step.save_output_to is None, step


# The script that issues those commands, under the same kinds of rule as the package. It holds no SDK
# handle; what it holds is `subprocess`, and a command line is all it takes to approve a proposal.
UPKEEP_IMPORTS = {'argparse', 'datetime', 'exchange_calendars', 'json', 'os', 'pandas', 'subprocess', 'sys',
                  '__future__:annotations', 'dataclasses:dataclass', 'dataclasses:field', 'pathlib:Path',
                  'typing:Callable', 'typing:List', 'typing:Optional', 'typing:Sequence',
                  'trader.rebalance.plan:MAX_TARGET_AGE_SESSIONS',       # a number: how long a decision can be traded
                  'trader.rebalance.targets:default_targets_dir'}
UPKEEP_MODULE_MEMBERS = {
    'argparse': {'ArgumentParser'}, 'datetime': {'date', 'datetime', 'timezone'},
    'exchange_calendars': {'get_calendar'}, 'json': {'dumps', 'loads'}, 'os': {'environ'},
    'pandas': {'Timestamp'}, 'subprocess': {'DEVNULL', 'PIPE', 'STDOUT', 'run'},
    'sys': {'executable', 'exit', 'path', 'stderr'}}
UPKEEP_SYNTAX = {'AnnAssign', 'Assign', 'Attribute', 'AugAssign', 'BinOp', 'BoolOp', 'Call', 'ClassDef',
                 'Compare', 'Constant', 'Continue', 'Dict', 'ExceptHandler', 'Expr', 'For', 'FormattedValue',
                 'FunctionDef', 'GeneratorExp', 'If', 'IfExp', 'Import', 'ImportFrom', 'JoinedStr', 'List',
                 'ListComp', 'Module', 'Name', 'NamedExpr', 'Raise', 'Return', 'Slice', 'Subscript', 'Try',
                 'Tuple', 'UnaryOp', 'alias', 'arg', 'arguments', 'comprehension', 'keyword'}
UPKEEP_ATTRIBUTES = {'ArgumentParser', 'DEVNULL', 'PIPE', 'STDOUT', 'Timestamp', 'add_argument', 'argv',
                     'candidate', 'capital', 'continue_on', 'date_to_session', 'datetime', 'dry_run', 'dumps',
                     'environ', 'executable', 'exists', 'exit', 'expanduser', 'get_calendar', 'glob', 'is_dir',
                     'iterdir', 'loads', 'mkdir', 'name', 'output', 'params', 'parent', 'parse_args', 'path',
                     'previous_session', 'read_text', 'resolve', 'returncode', 'run', 'save_output_to',
                     'session', 'session_close', 'sessions_distance', 'skip_bars', 'skipped_because', 'sleeve', 'stderr', 'stdout',
                     'stem', 'step', 'targets_dir', 'timezone', 'tz', 'tz_convert', 'tz_localize', 'write_text'}
# The builtins the package may touch, less the ones that reach a member by name or make a new kind of
# object (the script needs none of them), plus the module docstring it prints as its --help.
UPKEEP_BUILTINS = (BUILTINS_USED - {'getattr', 'type', 'super', 'callable', 'classmethod', 'staticmethod',
                                    'property'}) | {'__doc__'}


def _every_import(name: str) -> set[str]:
    """'module' for `import module` and 'module:name' for `from module import name`: all of them."""
    found: set[str] = set()
    for node in ast.walk(_tree(name)):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert '.' not in alias.name, f'{_where(name, node)}: `import {alias.name}` (use `from`)'
            found |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, f'{_where(name, node)}: relative import'
            found |= {f'{node.module}:{alias.name}' for alias in node.names}
    return found


def test_the_upkeep_script_imports_exactly_these_and_reads_its_modules_only_for_these_members():
    assert _declared_encoding(UPKEEP) == 'utf-8'
    assert _every_import(UPKEEP_KEY) == UPKEEP_IMPORTS       # no SDK, no importlib, no typing but four names
    assert _read_off_modules(UPKEEP_KEY) == UPKEEP_MODULE_MEMBERS


def test_the_upkeep_script_starts_processes_in_one_place_from_the_planned_steps_and_no_shell():
    tree, parents = _tree(UPKEEP_KEY), _parents(UPKEEP_KEY)
    off_subprocess: dict[str, list] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == 'subprocess':
            off_subprocess.setdefault(node.attr, []).append(node)
    assert {member: len(reads) for member, reads in off_subprocess.items()} == {
        'run': 1, 'PIPE': 1, 'STDOUT': 1, 'DEVNULL': 1}
    (run,) = off_subprocess['run']
    call = parents[run]
    # called where it stands: `launch = subprocess.run; launch(['mmr', 'approve', '3'])` reads the same
    # member and is a command that is none of the eight
    assert isinstance(call, ast.Call) and call.func is run, (
        f'{_where(UPKEEP_KEY, run)}: subprocess.run used as a value (aliased or handed on)')
    assert [ast.unparse(argument) for argument in call.args] == ['list(step.argv)']
    assert {keyword.arg: ast.unparse(keyword.value) for keyword in call.keywords} == {
        'cwd': 'str(REPO)', 'env': 'environment', 'text': 'True', 'stdout': 'subprocess.PIPE',
        'stderr': 'subprocess.STDOUT', 'stdin': 'subprocess.DEVNULL'}                       # and no shell=
    for member in ('PIPE', 'STDOUT', 'DEVNULL'):
        assert parents[off_subprocess[member][0]] in call.keywords
    steps_built_in = {_enclosing_function(UPKEEP_KEY, node).name for node in ast.walk(tree)
                      if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == 'Step'}
    assert steps_built_in == {'plan_steps'}
    # ... and the class itself is never handed on: outside annotations it is called, or it is in the one
    # type alias
    elsewhere = [node for node in ast.walk(tree)
                 if isinstance(node, ast.Name) and node.id == 'Step' and isinstance(node.ctx, ast.Load)
                 and not (isinstance(parents[node], ast.Call) and parents[node].func is node)
                 and id(node) not in _annotations(UPKEEP_KEY)]
    assert [ast.unparse(_statement(parents, node)) for node in elsewhere] == [
        "Runner = Callable[[Step], 'tuple[int, str]']"]
    # the program every command is run with is the interpreter the job itself runs under: the plan is
    # asked for in one place, which does not name another
    assert [ast.unparse(node) for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == 'plan_steps'] == [
        'plan_steps(session, sleeves, targets_dir, first_of_month=first, '
        'retry_for=None if first or too_late else decision, skip_bars=args.skip_bars)']
    signature = _function(UPKEEP_KEY, 'plan_steps').args
    assert [ast.unparse(default) for argument, default in zip(signature.kwonlyargs, signature.kw_defaults)
            if argument.arg == 'python'] == ['sys.executable']
    # ... and what is run is what was planned. The runner takes anything that has an `argv`: a class
    # with five attributes is not a Step, is not built by `Step(`, and would be run all the same. The
    # plan, the loop over it and the runner are each called in one place, and the list between them is
    # bound once and handed on as it is.
    for helper in ('plan_steps', 'run_steps', '_subprocess_runner'):
        (use,) = [node for node in ast.walk(tree)
                  if isinstance(node, ast.Name) and node.id == helper and isinstance(node.ctx, ast.Load)]
        assert isinstance(parents[use], ast.Call) and parents[use].func is use, f'{helper} used as a value'
        assert _enclosing_function(UPKEEP_KEY, use).name == 'main', helper
    main = _function(UPKEEP_KEY, 'main')
    assert sorted({ast.unparse(_statement(parents, node)) for node in ast.walk(main)
                   if isinstance(node, ast.Name) and node.id == 'steps'}) == [
        "for step in steps:\n    print('  ' + ' '.join(step.argv))",
        'ok, lines = summarise(run_steps(steps, _subprocess_runner(environment)))',
        'steps = plan_steps(session, sleeves, targets_dir, first_of_month=first, '
        'retry_for=None if first or too_late else decision, skip_bars=args.skip_bars)']


def test_the_commands_inherit_the_jobs_environment_plus_one_setting_and_run_from_the_repository():
    """A command is its arguments AND its environment: LOG_CFG, PYTHONPATH or TRADER_CONFIG handed to
    `python -m trader.rebalance plan` make it another program. Every statement that touches the
    environment the commands are given, whole; and the one change the script makes to where Python
    looks for modules."""
    tree, parents = _tree(UPKEEP_KEY), _parents(UPKEEP_KEY)
    touching = sorted({ast.unparse(_statement(parents, node)) for node in ast.walk(tree)
                       if isinstance(node, ast.Name) and node.id == 'environment'})
    assert touching == [
        'done = subprocess.run(list(step.argv), cwd=str(REPO), env=environment, text=True, stdout=subprocess.PIPE, '
        'stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)',
        'environment = dict(os.environ)',
        "environment.setdefault('LOWFREQ_RESEARCH_CONFIG', os.environ.get('TRADER_CONFIG') or "
        "str(Path('~/.config/mmr/trader.yaml').expanduser()))",
        'ok, lines = summarise(run_steps(steps, _subprocess_runner(environment)))']
    assert _environment_reads(UPKEEP_KEY) == ['dict(os.environ)', "os.environ.get('TRADER_CONFIG')"]
    assert [ast.unparse(_statement(parents, node)) for node in ast.walk(tree)
            if isinstance(node, ast.Attribute) and ast.unparse(node) == 'sys.path'] == ['sys.path.insert(0, str(REPO))']
    assert [ast.unparse(node) for node in tree.body if isinstance(node, ast.Assign)
            and ast.unparse(node.targets[0]) == 'REPO'] == ['REPO = Path(__file__).resolve().parent.parent']


def _statement(parents: dict, node: ast.AST) -> ast.stmt:
    while not isinstance(node, ast.stmt):
        node = parents[node]
    return node


def test_the_upkeep_script_is_written_in_the_listed_constructs_names_builtins_and_strings():
    tree = _tree(UPKEEP_KEY)
    assert _constructs(tree) == UPKEEP_SYNTAX and not {'Match', 'MatchClass', 'Await', 'Yield'} & UPKEEP_SYNTAX
    names = _attributes(UPKEEP_KEY)
    assert _listed_kind(names) == UPKEEP_ATTRIBUTES, (
        f'not listed {sorted(_listed_kind(names) - UPKEEP_ATTRIBUTES)}; listed but no longer used '
        f'{sorted(UPKEEP_ATTRIBUTES - _listed_kind(names))}')
    assert {name for name in names if _is_dunder(name)} == set()
    assert names & _introspection_surface() == set()
    assert names & _trading_surface() == {'add',          # set.add
                                          'get',          # dict.get, os.environ.get
                                          'resolve',      # Path.resolve
                                          'run'}          # subprocess.run: the rule above
    touched = {node.id for node in _names_used(UPKEEP_KEY)} & set(dir(builtins))
    assert touched <= UPKEEP_BUILTINS, f'not allowed: {sorted(touched - UPKEEP_BUILTINS)}'
    assert not UPKEEP_BUILTINS & {'eval', 'exec', 'compile', '__import__', 'getattr', 'setattr', 'delattr', 'globals',
                                  'locals', 'vars', 'open', 'type', 'dir', 'hasattr', 'object', 'next', 'iter'}
    assert {node.id for node in ast.walk(tree) if isinstance(node, ast.Name) and _is_dunder(node.id)} == {
        '__doc__', '__file__', '__name__'}
    assert _taken_from(UPKEEP_KEY).get('__future__') == {'annotations'}
    assert _annotation_strings(tree) == {'tuple[int, str]', 'tuple[bool, List[str]]'}
    sharp = _trading_surface() | {'_mmr'} | set(dir(builtins))
    assert {text for _, text in _strings(UPKEEP_KEY) if text in sharp} == {
        'id',             # a key of the targets file's `strategy`
        'next',           # a direction: the first session on or after a month's first day
        'reconcile'}      # the name of a step


def test_the_only_file_the_upkeep_script_writes_is_the_dry_run_it_saves():
    """A file is another way to change what trades (rule 7). The job writes one: the plan's output,
    under the reports directory, named for the sleeve and the session the decision is for."""
    import pathlib
    tree = _tree(UPKEEP_KEY)
    assert _attributes(UPKEEP_KEY) & {member for member in dir(pathlib.Path) if not _is_dunder(member)} == {
        'exists', 'expanduser', 'glob', 'is_dir', 'iterdir', 'mkdir', 'name', 'parent', 'read_text', 'resolve',
        'stem', 'write_text'}
    writes = sorted(ast.unparse(node) for node in ast.walk(tree) if isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute) and node.func.attr in ('mkdir', 'write_text'))
    assert writes == ['step.save_output_to.parent.mkdir(parents=True, exist_ok=True)',
                      "step.save_output_to.write_text(output, encoding='utf-8')"]
    assert [ast.unparse(node.value) for node in ast.walk(tree)
            if isinstance(node, ast.keyword) and node.arg == 'save_output_to'] == ['dry_run']
    assert [ast.unparse(node.value) for node in ast.walk(tree) if isinstance(node, ast.Assign)
            and ast.unparse(node.targets[0]) == 'dry_run'] == [
        "reports_dir / f'sleeve_{sleeve}_{decision}_plan.txt'"]


# ---------------------------------------------------------------------------
# 10. ... and the text those rules were established for
# ---------------------------------------------------------------------------
#
# The rule that draws runs shows what the job plans for the sessions, sleeves and decisions it draws,
# and the rules after it bound what the script can NAME. Neither sees a branch that no drawn run takes
# and that needs nothing new. `(python, 'scripts/fetch_splits.py', sleeve)` in place of the reconcile
# command, for a sleeve whose name is forty characters long, is built from strings the script already
# holds; so is one more flag on the last session of a year; and `('sh', '-c', ...)` is three strings
# that are the name of nothing. Until 2026-12-11 six such edits passed every rule of this file, and
# every test of the job (the bench has them: "upkeep: ... for one sleeve", "... on one day").
#
# So the definitions that stand between a targets file and a process are held to the text those rules
# were established for: what a step is, where a sleeve's candidate, capital and parameters are read,
# how the capital is written on a command line, the plan, the loop that runs it and the function that
# starts a process. They are compared as syntax
# trees - layout, comments and docstrings stay free. And the names that text reads cannot be given
# another meaning behind its back: each name of the module is bound once in the whole file, the module
# binds no builtin, and nothing assigns an attribute or an item. (Two edits that leave the text alone
# passed everything as well: a `def tuple(parts)` for the whole module, which is what the plan builds
# a command with, and `sys.executable = '/bin/sh'`, which is the program every command is run with.)
#
# The branches of that text are few, and the drawn runs take each of them both ways: the bars are
# skipped or not; a sleeve is due (no decision yet, on a month's first session or on a later one that
# tries it again) or not; any sleeve is due or none; a later session finds the dry run saved or makes it;
# a decision has parameters or none; a capital is carried by six significant digits or is
# not (the bands draw whole dollars and floats alike). Reading a targets file either raises or takes
# one path. The loop's branches (a failed step, a step that may fail, a saved dry run) are the subject of
# tests/test_sleeve_upkeep.py::TestRunning and can skip a planned step, never add one.
#
# To change one of these definitions: change it, read the rules of section 9 against the new text (is
# every branch of it taken by a drawn run? is every command it can build one of COMMANDS, about its
# own sleeve?), then bring the text below into line - the failure prints the difference.
UPKEEP_CHAIN = '''
@dataclass(frozen=True)
class Step:
    name: str
    argv: Sequence[str]
    sleeve: str = ''
    save_output_to: Optional[Path] = None
    continue_on: Sequence[int] = ()


@dataclass(frozen=True)
class SleeveSpec:
    sleeve: str
    candidate: str
    capital: float
    params: dict = field(default_factory=dict)
    newest_as_of: Optional[dt.date] = None


def _as_of(path: Path) -> Optional[dt.date]:
    try:
        return dt.date.fromisoformat(path.stem)
    except ValueError:
        return None


def has_decision(targets_dir: Path, sleeve: str, decision: dt.date) -> bool:
    return any((when := _as_of(path)) is not None and when >= decision
               and (when.year, when.month) == (decision.year, decision.month)
               for path in (targets_dir / sleeve).glob('*.json'))


def sleeve_spec(targets_dir: Path, sleeve: str) -> SleeveSpec:
    dated = sorted((when, path) for path in (targets_dir / sleeve).glob('*.json')
                   if (when := _as_of(path)) is not None)
    if not dated:
        raise ValueError(f'sleeve {sleeve!r} has no <as_of>.json under {targets_dir / sleeve}')
    newest_as_of, newest = dated[-1]
    document = json.loads(newest.read_text(encoding='utf-8'))
    strategy = document.get('strategy') or {}
    family, candidate_id = strategy.get('family'), strategy.get('id')
    capital = document.get('capital_usd')
    if not family or not candidate_id:
        raise ValueError(f'{newest} names no strategy family/id')
    if not isinstance(capital, (int, float)) or isinstance(capital, bool) or not capital > 0:
        raise ValueError(f'{newest} carries no positive capital_usd')
    return SleeveSpec(sleeve=sleeve, candidate=f'{family}/{candidate_id}', capital=float(capital),
                      params=dict(strategy.get('params') or {}), newest_as_of=newest_as_of)


def capital_argument(capital: float) -> str:
    text = f'{capital:g}'
    return text if float(text) == capital else repr(capital)


def plan_steps(session: dt.date, sleeves: Sequence[str], targets_dir: Path, *, first_of_month: bool,
               retry_for: Optional[dt.date] = None, python: str = sys.executable, reports_dir: Path = REPORTS,
               skip_bars: bool = False) -> List[Step]:
    day = session.isoformat()
    steps: List[Step] = []
    if not skip_bars:
        steps.append(Step('bars', (python, 'scripts/build_pit_universe.py', '--incremental', '--end', day)))
        steps.append(Step('splits', (python, 'scripts/fetch_splits.py')))
        steps.append(Step('adjust', (python, 'scripts/pit_split_adjust.py', '--apply', '--accept-refusals'),
                          continue_on=(ADJUST_SOMETHING_REFUSED,)))
    decision = session if first_of_month else retry_for
    due = [sleeve for sleeve in sleeves
           if decision is not None and not has_decision(targets_dir, sleeve, decision)]
    for sleeve in sleeves:
        steps.append(Step('reconcile', (python, '-m', 'trader.rebalance', 'reconcile', '--sleeve', sleeve), sleeve))
        steps.append(Step('track', (python, '-m', 'trader.lowfreq_live', 'track', '--sleeve', sleeve), sleeve))
    if due:
        steps.append(Step('fundamentals', (python, 'scripts/fetch_fundamentals.py', '--incremental'),
                          continue_on=(FUNDAMENTALS_SOME_NAMES_FAILED,)))
    for sleeve in sleeves:
        dry_run = reports_dir / f'sleeve_{sleeve}_{decision}_plan.txt'
        if sleeve in due:
            spec = sleeve_spec(targets_dir, sleeve)
            argv = [python, '-m', 'trader.lowfreq_live', 'targets', spec.candidate, '--sleeve', sleeve,
                    '--capital', capital_argument(spec.capital), '--as-of', str(decision)]
            if spec.params:
                argv += ['--params', json.dumps(spec.params, sort_keys=True)]
            steps.append(Step('targets', tuple(argv), sleeve))
        elif retry_for is None or dry_run.exists():
            continue
        steps.append(Step('plan', (python, '-m', 'trader.rebalance', 'plan', '--sleeve', sleeve), sleeve,
                          save_output_to=dry_run))
    return steps


def run_steps(steps: Sequence[Step], runner: Runner) -> List[Outcome]:
    outcomes: List[Outcome] = []
    failed_sleeves: set = set()
    shared_failure = ''
    for step in steps:
        if shared_failure:
            outcomes.append(Outcome(step, None, skipped_because=f'{shared_failure} failed'))
            continue
        if step.sleeve and step.sleeve in failed_sleeves:
            outcomes.append(Outcome(step, None, skipped_because=f'an earlier step for {step.sleeve} failed'))
            continue
        code, output = runner(step)
        outcomes.append(Outcome(step, code, output))
        if code != 0 and code in step.continue_on:
            continue
        if code != 0:
            if step.sleeve:
                failed_sleeves.add(step.sleeve)
            else:
                shared_failure = step.name
        elif step.save_output_to is not None:
            step.save_output_to.parent.mkdir(parents=True, exist_ok=True)
            step.save_output_to.write_text(output, encoding='utf-8')
    return outcomes


def _subprocess_runner(environment: dict) -> Runner:
    def run(step: Step) -> 'tuple[int, str]':
        done = subprocess.run(list(step.argv), cwd=str(REPO), env=environment, text=True,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
        return done.returncode, done.stdout or ''
    return run
'''


def _without_docstrings(definition: ast.AST) -> ast.AST:
    """A copy with no docstring in it or in anything defined inside it (the parsed module is cached and
    is left as it is)."""
    definition = copy.deepcopy(definition)
    for node in ast.walk(definition):
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)) and ast.get_docstring(node, clean=False) is not None:
            node.body = node.body[1:] or [ast.Pass()]
    return definition


def _module_scope(node: ast.AST):
    """Every node Python evaluates in the MODULE's scope. The body of a function or of a class is a
    scope of its own; its decorators, the default values of its parameters and its base classes are
    not - `def f(x=(tuple := other))` gives `tuple` another meaning for the whole module."""
    for child in ast.iter_child_nodes(node):
        yield child
        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            evaluated_outside = [*getattr(child, 'decorator_list', []), *child.args.defaults,
                                 *[default for default in child.args.kw_defaults if default is not None]]
        elif isinstance(child, ast.ClassDef):
            evaluated_outside = [*child.decorator_list, *child.bases, *child.keywords]
        else:
            yield from _module_scope(child)
            continue
        for part in evaluated_outside:
            yield part
            yield from _module_scope(part)


def _binds(node: ast.AST) -> list[str]:
    """The names a node gives a meaning to: a definition, an assignment of any kind, an import, `except
    ... as name`."""
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        return [node.name]
    if isinstance(node, ast.Name) and not isinstance(node.ctx, ast.Load):
        return [node.id]
    if isinstance(node, ast.alias):
        return [node.asname or node.name.split('.')[0]]
    if isinstance(node, ast.ExceptHandler) and node.name:
        return [node.name]
    return []


def test_what_stands_between_a_targets_file_and_a_process_is_the_text_these_rules_were_established_for():
    tree = _tree(UPKEEP_KEY)
    reviewed = {node.name: node for node in ast.parse(UPKEEP_CHAIN).body}
    assert set(reviewed) == {'Step', 'SleeveSpec', '_as_of', 'has_decision', 'sleeve_spec', 'capital_argument',
                             'plan_steps', 'run_steps', '_subprocess_runner'}
    here = {node.name: node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.ClassDef))}
    found, differences = [], []          # everything that is wrong, one line; then what differs, in full
    for name, text in reviewed.items():
        if name not in here:
            found.append(f'{name} is not defined at the top level of the module')
            continue
        now = _without_docstrings(here[name])
        if ast.dump(now) != ast.dump(text):
            lines = list(difflib.unified_diff(ast.unparse(text).splitlines(), ast.unparse(now).splitlines(),
                                              f'{name}, as it is held here', f'{name}, in {UPKEEP_KEY}', lineterm=''))
            found.append(f'{name} is not the text the rules about the upkeep job were established for '
                         f'({sum(line[:1] in ("+", "-") for line in lines[2:])} lines differ)')
            differences += lines
    # ... and the names that text reads mean what they meant. A name of the module has ONE binding in
    # the whole file: not a second one in the module, and not a parameter, a local or a nested function
    # of that name either - `def run_steps(planned, runner)` inside main() is what main() would then call.
    # And the module binds no builtin: `def tuple(parts)` is what plan_steps would build a command with.
    of_the_module = {name for node in _module_scope(tree) for name in _binds(node)}
    bound: dict[str, int] = {}
    for node in ast.walk(tree):
        for name in (*_binds(node), *([node.arg] if isinstance(node, ast.arg) else [])):
            bound[name] = bound.get(name, 0) + 1
    for name in sorted(of_the_module):
        if bound[name] != 1:
            found.append(f'{name} is bound {bound[name]} times')
        if name in dir(builtins):
            found.append(f'the builtin {name} is given another meaning')
    # ... nor is anything they are read off changed in place: `json.dumps = ...`, `sys.executable = ...`
    found += [f'assigned in place: {ast.unparse(node)}' for node in ast.walk(tree)
              if isinstance(node, (ast.Attribute, ast.Subscript)) and not isinstance(node.ctx, ast.Load)]
    assert not found, '; '.join(found) + '\n' + '\n'.join(differences)
