"""The functions the kernel declares side-effect free are - checked in their source.

Until 2026-12-10 purity was enforced at RUNTIME by deal's ``@deal.has()`` /
``@deal.pure``, which do it by replacing ``socket.socket``, ``sys.stdout`` and
``sys.stderr`` for the whole process while the function runs. In a
multi-threaded service that injects exceptions into other threads (see
``tests/invariants/test_contracts_leave_the_process_alone.py``), so those
decorators are gone and nothing at runtime checks purity any more.

This is what replaced it, and it is the stronger check of the two: the runtime
patch only noticed a print or a socket on the paths a test happened to
execute; this reads every statement. A function is side-effect free here when
its body

  * refers only to its own parameters and locals, a short list of pure
    builtins, ``math``, names from ``typing``, exceptions, and module-level
    constants, classes and functions of ``trader`` - and every function it
    refers to passes the same check, transitively, across modules;
  * has no ``global`` / ``nonlocal``;
  * never stores into, or calls a mutating method on, a parameter or a
    module-level object.

WHAT IS CHECKED: every module-level function under ``trader/`` decorated
``@deal.safe`` (the half of ``@deal.pure`` that remains: "raises nothing"),
plus the three that carried ``@deal.has()`` alone. **To declare a new kernel
function side-effect free, decorate it ``@deal.safe``; if it may raise, add
it to ``ALSO_SIDE_EFFECT_FREE`` below.** Purity is the premise of every
CrossHair result and of mutation testing's determinism, so it is worth a line.

It is a static approximation and says so: it cannot see through a call on an
object it was handed (``bar.something()``), and it trusts a module-level
UPPER_CASE name to be a constant.
"""

from __future__ import annotations

import ast
import builtins
import pathlib
from typing import Dict, List, Optional, Set, Tuple

import pytest

REPO = pathlib.Path(__file__).resolve().parent.parent

# Carried ``@deal.has()`` without ``@deal.pure`` (they raise to refuse, so they
# cannot be ``@deal.safe``).
ALSO_SIDE_EFFECT_FREE = {
    ('trader.trading.order_math', '_floor_shares_for_notional'),
    ('trader.trading.order_math', 'whole_shares_for_notional'),
    ('trader.trading.position_sizing', 'compute_atr'),
}

PURE_BUILTINS = {
    'abs', 'all', 'any', 'bool', 'dict', 'divmod', 'enumerate', 'filter', 'float', 'frozenset', 'int',
    'isinstance', 'issubclass', 'len', 'list', 'map', 'max', 'min', 'pow', 'range', 'repr', 'reversed',
    'round', 'set', 'slice', 'sorted', 'str', 'sum', 'tuple', 'type', 'zip',
    'None', 'True', 'False', 'NotImplemented', 'Ellipsis',
}
PURE_BUILTINS |= {name for name in dir(builtins)
                  if isinstance(getattr(builtins, name), type) and issubclass(getattr(builtins, name), BaseException)}
# The two other text-like builtin types beside `str`. `float()` parses all three, so a function that
# must tell a word from a number names them: `isinstance(value, (str, bytes, bytearray))` in
# close_order.finite_size (fix unit U28, BUG-24) is the use that needs them. Like `str` and `list`
# they build a value from their argument and reach nothing else; a parameter of either type that is
# changed in place is still reported by the mutation rules below.
PURE_BUILTINS |= {'bytes', 'bytearray'}

PURE_MODULES = {'math', 'typing'}

# Modules that are NOT pure as a whole, of which these attributes are: value
# types whose construction is arithmetic on its arguments. `pd.Timedelta(...)`
# passes; `pd.read_csv(...)` and the bare module object do not.
PURE_MODULE_ATTRIBUTES = {
    'pandas': {'Timedelta', 'Timestamp'},
    # A time of day is a value: parsing one from text reads nothing. `dt.datetime` (now, today,
    # utcnow) and `dt.date` (today) read the clock and stay out.
    'datetime': {'time'},
}

# Classes of a module that is not pure as a whole which may be NAMED - handed to `isinstance`, or
# called to build a value from its arguments - and reached through only for the attributes listed
# beside them, each of which builds a value from its argument alone. `isinstance(x, dt.datetime)`
# asks what a value is and `dt.date.fromisoformat(text)` parses text; `dt.datetime.now()`,
# `dt.date.today()` (the clock) and `dt.date.fromtimestamp(x)` (the process's time zone) are
# reached through the same classes and stay reported, as `dt.datetime.fromisoformat` does until
# a function needs it. rebalance.splits._day (fix unit D125, BUG-19) reads an execution date as
# stored - a date, a timestamp or ISO text - with exactly these three uses.
PURE_MODULE_CLASSES = {
    'datetime': {'date': {'fromisoformat'}, 'datetime': set()},
}

# Names imported FROM a module that is not pure as a whole (`from module import name`) which are
# side-effect free as a bare name - called, or handed to `isinstance`. Anything reached THROUGH
# one (`Mapping.register(...)` changes a process-wide registry) is still reported, and so is
# every other name of those modules:
#   collections.abc.Mapping  an abstract class: `isinstance(value, Mapping)` asks what a value is
#                            and reads nothing else. config_findings.config_findings (fix unit
#                            D27, BUG-90) tells a limits section that is a mapping from one
#                            that is not;
#   dataclasses.fields       the fields a dataclass declares, a tuple built from the class's own
#                            definition. gate_decision.coerce_limit reads the limit names with
#                            it, and D27's function calls coerce_limit to ask whether a written
#                            limit is usable - the first function declared side-effect free to
#                            reach it.
#   fractions.Fraction       an exact rational built from its arguments; arithmetic on one is exact
#                            and reads nothing. rebalance.splits (fix unit D125, BUG-19) counts a
#                            fill after a split in it, so that 45 shares x 7/5 are 63 and not
#                            62.99999999999999;
#   decimal.Decimal          a stored number as the decimal it is written as (`Decimal(repr(x))`),
#                            the step before the Fraction above: building one from text is exact.
#                            ARITHMETIC between Decimals reads the thread's decimal context
#                            (precision, rounding), which this check cannot see - it does not look
#                            at operators - and splits.py does none. `getcontext`, `setcontext`
#                            and `localcontext`, the names that read or change that context, stay
#                            reported.
PURE_IMPORTED_NAMES = {
    ('collections.abc', 'Mapping'),
    ('dataclasses', 'fields'),
    ('decimal', 'Decimal'),
    ('fractions', 'Fraction'),
}

# One call written exactly so, with both names imported from `datetime`:
#
#     datetime.fromtimestamp(instant, timezone.utc)
#
# an instant as a UTC date-time - arithmetic on its first argument. Without the zone the same call
# reads the process's time zone, and `datetime.now()` / `utcnow()` / `today()` read the clock: every
# other use of either name is reported. quote_usability._clock_time (fix unit D58, BUG-64) words
# the instant market data was lost as a UTC time of day with it.
UTC_INSTANT_CALL = (('datetime', 'datetime'), 'fromtimestamp', ('datetime', 'timezone'), 'utc')

MUTATING_METHODS = {
    'add', 'append', 'clear', 'discard', 'extend', 'insert', 'pop', 'popitem', 'remove', 'reverse',
    'setdefault', 'sort', 'update', 'write', 'writelines',
}


class Module:
    """What a module binds at its top level, as far as this check needs to know."""

    def __init__(self, name: str) -> None:
        self.name = name
        path = REPO / (name.replace('.', '/') + '.py')
        self.tree = ast.parse(path.read_text())
        self.functions: Dict[str, ast.AST] = {}
        self.classes: Set[str] = set()
        self.constants: Set[str] = set()
        self.modules: Dict[str, str] = {}                 # local name -> imported module
        self.imported: Dict[str, Tuple[str, str]] = {}    # local name -> (module, name)
        for node in self.tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                self.functions[node.name] = node
            elif isinstance(node, ast.ClassDef):
                self.classes.add(node.name)
            elif isinstance(node, (ast.Assign, ast.AnnAssign)):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                for target in targets:
                    for leaf in ast.walk(target):
                        if isinstance(leaf, ast.Name):
                            self.constants.add(leaf.id)
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    self.modules[alias.asname or alias.name.split('.')[0]] = alias.name
            elif isinstance(node, ast.ImportFrom) and node.module:
                for alias in node.names:
                    self.imported[alias.asname or alias.name] = (node.module, alias.name)


_MODULES: Dict[str, Module] = {}


def _module(name: str) -> Module:
    if name not in _MODULES:
        _MODULES[name] = Module(name)
    return _MODULES[name]


def _bound_names(function: ast.AST) -> Tuple[Set[str], Set[str]]:
    """(parameters, every name the body binds: locals, loop targets, comprehension variables, nested defs)."""
    parameters: Set[str] = set()
    bound: Set[str] = set()
    for node in ast.walk(function):
        if isinstance(node, ast.arg):
            bound.add(node.arg)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
            bound.add(node.id)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and node is not function:
            bound.add(node.name)
        elif isinstance(node, ast.ExceptHandler) and node.name:
            bound.add(node.name)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            bound.update((alias.asname or alias.name).split('.')[0] for alias in node.names)
    arguments = function.args  # type: ignore[attr-defined]
    for arg in arguments.posonlyargs + arguments.args + arguments.kwonlyargs:
        parameters.add(arg.arg)
    for arg in (arguments.vararg, arguments.kwarg):
        if arg is not None:
            parameters.add(arg.arg)
    return parameters, bound


def _root(node: ast.AST) -> Optional[str]:
    while isinstance(node, (ast.Attribute, ast.Subscript)):
        node = node.value
    return node.id if isinstance(node, ast.Name) else None


def impurities(module_name: str, function_name: str, _seen: Optional[Set[Tuple[str, str]]] = None) -> List[str]:
    """Every reason this function is not side-effect free by the rules above ([] when it is)."""
    seen = _seen if _seen is not None else set()
    key = (module_name, function_name)
    if key in seen:
        return []
    seen.add(key)
    module = _module(module_name)
    function = module.functions.get(function_name)
    where = f'{module_name}.{function_name}'
    if function is None:
        return [f'{where}: no such module-level function']
    parameters, bound = _bound_names(function)
    problems: List[str] = []
    body = [node for statement in function.body for node in ast.walk(statement)]  # type: ignore[attr-defined]
    # The annotation of a LOCAL (`events: list[Event] = []`) is never evaluated: inside a function
    # Python keeps no annotations and runs none of them, so what one names is not something the
    # function reads (rebalance.splits names a module-level type alias this way; fix unit D125).
    # The value after the `=` is read as before, and so is an annotation in a class body nested in
    # the function, which IS evaluated.
    in_nested_class = {id(inner) for node in body if isinstance(node, ast.ClassDef) for inner in ast.walk(node)}
    never_evaluated = {id(leaf) for node in body
                       if isinstance(node, ast.AnnAssign) and id(node) not in in_nested_class
                       for leaf in ast.walk(node.annotation)}
    body = [node for node in body if id(node) not in never_evaluated]
    # `module.Attribute` where that attribute of that module is a pure value type.
    allowed_module_uses = {
        id(node.value) for node in body
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name)
        and node.attr in PURE_MODULE_ATTRIBUTES.get(module.modules.get(node.value.id, ''), ())
    }
    # `module.Class` named and not reached through, or reached through for an attribute listed for it.
    reached_for = {id(node.value): node.attr for node in body
                   if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Attribute)}
    for node in body:
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            may_reach = PURE_MODULE_CLASSES.get(module.modules.get(node.value.id, ''), {}).get(node.attr)
            if may_reach is not None and (id(node) not in reached_for or reached_for[id(node)] in may_reach):
                allowed_module_uses.add(id(node.value))
    # `name.attribute`: whatever `name` is, the function reaches through it.
    reached_through = {
        id(node.value) for node in body
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name)
    }
    # The two names of `datetime.fromtimestamp(instant, timezone.utc)`, in that call and nowhere else.
    utc_instant_names: Set[int] = set()
    klass, method, zone, constant = UTC_INSTANT_CALL
    for node in body:
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == method
                and isinstance(node.func.value, ast.Name) and len(node.args) == 2 and not node.keywords):
            continue
        second = node.args[1]
        if not (isinstance(second, ast.Attribute) and second.attr == constant and isinstance(second.value, ast.Name)):
            continue
        called, named = node.func.value.id, second.value.id
        if (called not in bound and named not in bound
                and module.imported.get(called) == klass and module.imported.get(named) == zone):
            utc_instant_names.update((id(node.func.value), id(second.value)))
    for node in body:
        line = getattr(node, 'lineno', 0)
        if isinstance(node, (ast.Global, ast.Nonlocal)):
            problems.append(f'{where}:{line} declares {"global" if isinstance(node, ast.Global) else "nonlocal"} '
                            f'{", ".join(node.names)}')
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            problems.append(f'{where}:{line} imports inside the function')
        elif isinstance(node, (ast.Attribute, ast.Subscript)) and isinstance(node.ctx, (ast.Store, ast.Del)):
            root = _root(node)
            if root is not None and (root in parameters or root not in bound):
                problems.append(f'{where}:{line} stores into {root!r}, which it did not create')
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in MUTATING_METHODS:
            root = _root(node.func)
            if root is not None and (root in parameters or root not in bound):
                problems.append(f'{where}:{line} calls .{node.func.attr}() on {root!r}, which it did not create')
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            name = node.id
            if name in bound or name in PURE_BUILTINS:
                continue
            if name in module.modules:
                if module.modules[name] not in PURE_MODULES and id(node) not in allowed_module_uses:
                    problems.append(f'{where}:{line} uses module {module.modules[name]!r}')
            elif name in module.functions:
                problems.extend(impurities(module_name, name, seen))
            elif name in module.classes:
                continue
            elif name in module.imported:
                source, original = module.imported[name]
                if source in PURE_MODULES:
                    continue
                if (source, original) in PURE_IMPORTED_NAMES and id(node) not in reached_through:
                    continue
                if id(node) in utc_instant_names:
                    continue
                if not source.startswith('trader.'):
                    problems.append(f'{where}:{line} uses {name!r} from {source!r}')
                elif original in _module(source).functions:
                    problems.extend(impurities(source, original, seen))
                # a class or a constant of another trader module: fine
            elif name in module.constants:
                if name != name.upper():
                    problems.append(f'{where}:{line} reads module-level {name!r}, which is not named as a constant')
            else:
                problems.append(f'{where}:{line} refers to {name!r}, which is not a parameter, a local, a pure '
                                f'builtin or a module-level name')
    return problems


def _declared_side_effect_free() -> List[Tuple[str, str]]:
    found = set(ALSO_SIDE_EFFECT_FREE)
    for path in sorted((REPO / 'trader').rglob('*.py')):
        name = str(path.relative_to(REPO)).removesuffix('.py').replace('/', '.')
        for node in ast.parse(path.read_text()).body:
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for decorator in node.decorator_list:
                if (isinstance(decorator, ast.Attribute) and decorator.attr == 'safe'
                        and isinstance(decorator.value, ast.Name) and decorator.value.id == 'deal'):
                    found.add((name, node.name))
    return sorted(found)


DECLARED = _declared_side_effect_free()


def test_the_scan_finds_the_kernel():
    """An empty or tiny list would make every test below pass by saying nothing."""
    names = {f'{module}.{function}' for module, function in DECLARED}
    assert len(DECLARED) >= 38
    for expected in ('trader.trading.order_structure.structural_rejection',
                     'trader.trading.order_math.reducible_quantity',
                     'trader.trading.order_math.order_notional',
                     'trader.trading.order_math.whole_shares_for_notional',
                     'trader.trading.order_split.split_order',
                     'trader.trading.exit_class.reduces_exposure',
                     'trader.trading.protective_stop.protective_stop_plan',
                     'trader.data.proposal_transitions.is_valid_transition',
                     'trader.data.bar_quality.check_bar',
                     'trader.data.adjustment_seams.basis_verdict'):
        assert expected in names


@pytest.mark.parametrize('module, function', DECLARED, ids=[f'{m.split(".", 1)[1]}.{f}' for m, f in DECLARED])
def test_a_function_declared_side_effect_free_is(module, function):
    assert impurities(module, function) == []


class TestTheCheckItself:
    """Each rule, on a function that breaks it - a checker that accepts everything proves nothing."""

    def _check(self, tmp_path, monkeypatch, source: str, function: str = 'f') -> List[str]:
        package = tmp_path / 'trader' / 'probe'
        package.mkdir(parents=True, exist_ok=True)
        (package / 'case.py').write_text(source)
        monkeypatch.setitem(globals(), 'REPO', tmp_path)
        monkeypatch.setitem(globals(), '_MODULES', {})
        return impurities('trader.probe.case', function)

    def test_a_clean_function(self, tmp_path, monkeypatch):
        source = (
            'import math\n'
            'from typing import List, NamedTuple\n'
            'LIMIT = 3.0\n'
            'class Plan(NamedTuple):\n'
            '    quantity: float\n'
            'def _finite(x) -> bool:\n'
            '    return math.isfinite(x)\n'
            'def f(values: List[float], scale: float = 1.0) -> Plan:\n'
            '    out = []\n'
            '    for v in values:\n'
            '        if _finite(v) and v < LIMIT:\n'
            '            out.append(v * scale)\n'
            '    try:\n'
            '        total = sum(x for x in out)\n'
            '    except (TypeError, ValueError) as exc:\n'
            '        raise ValueError(str(exc))\n'
            '    return Plan(quantity=total)\n')
        assert self._check(tmp_path, monkeypatch, source) == []

    @pytest.mark.parametrize('body, said', [
        ('    print(x)\n    return x\n', "refers to 'print'"),
        ('    open("/tmp/x", "w")\n    return x\n', "refers to 'open'"),
        ('    logger.info("x")\n    return x\n', "reads module-level 'logger'"),
        ('    return time.time() + x\n', "uses module 'time'"),
        ('    return os.getpid() + x\n', "uses module 'os'"),
        ('    socket.socket()\n    return x\n', "uses module 'socket'"),
        ('    return random() + x\n', "uses 'random' from 'random'"),
        ('    global COUNT\n    COUNT = x\n    return x\n', 'declares global COUNT'),
        ('    x.append(1)\n    return x\n', "calls .append() on 'x'"),
        ('    x[0] = 1\n    return x\n', "stores into 'x'"),
        ('    x.field = 1\n    return x\n', "stores into 'x'"),
        ('    CACHE[x] = 1\n    return x\n', "stores into 'CACHE'"),
        ('    CACHE.update({x: 1})\n    return x\n', "calls .update() on 'CACHE'"),
        ('    import json\n    return x\n', 'imports inside the function'),
        ('    return state + x\n', "reads module-level 'state'"),
        ('    return undefined_name + x\n', "refers to 'undefined_name'"),
        ('    return _helper(x)\n', "refers to 'print'"),
        ('    return [print(v) for v in x]\n', "refers to 'print'"),
        ('    def inner():\n        return sys.stdout\n    return inner\n', "uses module 'sys'"),
    ])
    def test_each_kind_of_side_effect_is_reported(self, tmp_path, monkeypatch, body, said):
        source = (
            'import logging, os, socket, sys, time\n'
            'from random import random\n'
            'logger = logging.getLogger(__name__)\n'
            'CACHE = {}\n'
            'COUNT = 0\n'
            'state = 0\n'
            'def _helper(x):\n'
            '    print(x)\n'
            '    return x\n'
            'def f(x):\n' + body)
        problems = self._check(tmp_path, monkeypatch, source)
        assert problems, 'accepted a function with a side effect'
        assert any(said in problem for problem in problems), problems

    def test_a_value_type_of_an_impure_module_is_allowed_and_nothing_else_of_it(self, tmp_path, monkeypatch):
        """pandas reads files and the network; a Timedelta is arithmetic."""
        clean = 'import pandas as pd\ndef f(x):\n    return float(pd.Timedelta(x).total_seconds())\n'
        assert self._check(tmp_path, monkeypatch, clean) == []
        for body in ('    return pd.read_csv(x)\n', '    return pd\n', '    frame = pd.DataFrame(x)\n    return frame\n',
                     '    return pd.Timedelta(x) + pd.to_timedelta(x)\n'):
            problems = self._check(tmp_path, monkeypatch, 'import pandas as pd\ndef f(x):\n' + body)
            assert any("uses module 'pandas'" in problem for problem in problems), (body, problems)

    def test_a_time_of_day_is_a_value_and_the_clock_is_not(self, tmp_path, monkeypatch):
        """datetime reads the clock; a time of day parsed from text is arithmetic on its argument
        (auto_executor.kept_close_by_time, fix unit D71, is the function that needs it)."""
        clean = 'import datetime as dt\ndef f(x):\n    return dt.time.fromisoformat(x).tzinfo is None\n'
        assert self._check(tmp_path, monkeypatch, clean) == []
        for body in ('    return dt.datetime.now()\n', '    return dt.date.today()\n', '    return dt\n',
                     '    return dt.datetime.fromisoformat(x)\n',
                     '    return dt.time.fromisoformat(x), dt.datetime.utcnow()\n'):
            problems = self._check(tmp_path, monkeypatch, 'import datetime as dt\ndef f(x):\n' + body)
            assert any("uses module 'datetime'" in problem for problem in problems), (body, problems)

    def test_the_text_like_builtin_types_are_values_and_the_builtins_that_reach_outside_are_not(self, tmp_path, monkeypatch):
        """`bytes` and `bytearray` are types like `str`: close_order.finite_size (fix unit U28) names them to
        tell a word from a number. The builtins that read, write, or run what they are handed stay refused,
        and so does changing a parameter of either type in place."""
        clean = 'def f(x):\n    return None if isinstance(x, (str, bytes, bytearray)) else float(x)\n'
        assert self._check(tmp_path, monkeypatch, clean) == []
        for name in ('open', 'print', 'input', 'getattr', 'setattr', 'next', 'eval', 'exec', 'globals', 'memoryview'):
            problems = self._check(tmp_path, monkeypatch, f'def f(x):\n    return {name}\n')
            assert any(f"refers to '{name}'" in problem for problem in problems), (name, problems)
        problems = self._check(tmp_path, monkeypatch, 'def f(x):\n    x.extend(bytes(1))\n    return x\n')
        assert any("calls .extend() on 'x'" in problem for problem in problems), problems

    def test_an_instant_as_a_utc_date_time_is_arithmetic_and_every_other_use_of_the_two_names_is_not(
            self, tmp_path, monkeypatch):
        """`datetime.fromtimestamp(instant, timezone.utc)` reads its first argument and nothing else:
        quote_usability._clock_time (fix unit D58) words an instant as a UTC time of day with it.
        The same call without the zone reads the process's time zone, and the class's other
        constructors read the clock; they, the two names anywhere else, and a zone that only bears
        the name are reported."""
        head = 'from datetime import datetime, timezone\ndef f(x):\n'
        clean = head + "    return datetime.fromtimestamp(x, timezone.utc).strftime('%H:%M:%S UTC')\n"
        assert self._check(tmp_path, monkeypatch, clean) == []
        for body, said in [
                ('    return datetime.fromtimestamp(x)\n', "uses 'datetime' from 'datetime'"),
                ('    return datetime.fromtimestamp(x, None)\n', "uses 'datetime' from 'datetime'"),
                ('    return datetime.fromtimestamp(x, x)\n', "uses 'datetime' from 'datetime'"),
                ('    return datetime.fromtimestamp(x, tz=None)\n', "uses 'datetime' from 'datetime'"),
                ('    return datetime.now()\n', "uses 'datetime' from 'datetime'"),
                ('    return datetime.now(timezone.utc)\n', "uses 'datetime' from 'datetime'"),
                ('    return datetime.utcnow()\n', "uses 'datetime' from 'datetime'"),
                ('    return datetime.today()\n', "uses 'datetime' from 'datetime'"),
                ('    return datetime\n', "uses 'datetime' from 'datetime'"),
                ('    return datetime.now(timezone.utc)\n', "uses 'timezone' from 'datetime'"),
                ('    return timezone.utc\n', "uses 'timezone' from 'datetime'"),
                ('    return timezone(x)\n', "uses 'timezone' from 'datetime'"),
                ('    return datetime.fromtimestamp(x, timezone.utc), datetime.now()\n', "uses 'datetime' from 'datetime'"),
                ('    return datetime.fromtimestamp(x, timezone.utc), timezone.utc\n', "uses 'timezone' from 'datetime'")]:
            problems = self._check(tmp_path, monkeypatch, head + body)
            assert any(said in problem for problem in problems), (body, problems)
        # a parameter that only bears the zone's name is not the zone
        shadowed = 'from datetime import datetime, timezone\ndef f(x, timezone):\n    return datetime.fromtimestamp(x, timezone.utc)\n'
        problems = self._check(tmp_path, monkeypatch, shadowed)
        assert any("uses 'datetime' from 'datetime'" in problem for problem in problems), problems
        # and the call is `datetime`'s: another class with a method of that name is not it
        other = 'from datetime import date, timezone\ndef f(x):\n    return date.fromtimestamp(x, timezone.utc)\n'
        problems = self._check(tmp_path, monkeypatch, other)
        assert any("uses 'date' from 'datetime'" in problem for problem in problems), problems

    def test_a_date_is_a_value_when_it_is_named_or_parsed_and_the_clock_behind_the_same_class_is_not(
            self, tmp_path, monkeypatch):
        """rebalance.splits._day (fix unit D125) reads an execution date as it is stored: it asks
        `isinstance(value, dt.datetime)`, `isinstance(value, dt.date)` and parses ISO text with
        `dt.date.fromisoformat`. The two classes may be named and `date.fromisoformat` reached;
        everything else reached through them, the rest of the module and the module itself stay
        reported."""
        head = 'import datetime as dt\ndef f(x):\n'
        clean = head + ('    if isinstance(x, dt.datetime):\n        return x.date()\n'
                        '    if isinstance(x, dt.date):\n        return x\n'
                        '    return dt.date.fromisoformat(x[:10])\n')
        assert self._check(tmp_path, monkeypatch, clean) == []
        assert self._check(tmp_path, monkeypatch, head + '    return dt.date(x, 1, 1), dt.datetime(x, 1, 1)\n') == []
        for body in ('    return dt.datetime.now()\n', '    return dt.datetime.utcnow()\n', '    return dt.datetime.today()\n',
                     '    return dt.date.today()\n', '    return dt.date.fromtimestamp(x)\n',
                     '    return dt.datetime.fromtimestamp(x)\n', '    return dt.datetime.fromisoformat(x)\n',
                     '    return dt.datetime.strptime(x, "%Y")\n', '    return dt.date.min\n',
                     '    return dt.timedelta(x)\n', '    return dt.timezone.utc\n', '    return dt\n',
                     '    return isinstance(x, dt.date), dt.date.today()\n',
                     '    return dt.date.fromisoformat(x), dt.datetime.now()\n'):
            problems = self._check(tmp_path, monkeypatch, head + body)
            assert any("uses module 'datetime'" in problem for problem in problems), (body, problems)
        # the allowance is the `datetime` module's, not any module with a `date` in it
        problems = self._check(tmp_path, monkeypatch, 'import time as dt\ndef f(x):\n    return dt.date.fromisoformat(x)\n')
        assert any("uses module 'time'" in problem for problem in problems), problems

    def test_an_exact_rational_and_a_decimal_are_values_and_the_decimal_context_is_not(self, tmp_path, monkeypatch):
        """`Fraction(Decimal(repr(x)))` is how rebalance.splits (fix unit D125) reads a stored number
        as the decimal it is written as. The two types may be called by their bare names; reached
        through, or by way of their modules, they are reported, and so is every name that reads or
        changes the decimal context."""
        head = ('import decimal\nimport fractions\n'
                'from decimal import Decimal, getcontext, localcontext, setcontext\n'
                'from fractions import Fraction\n'
                'def f(x):\n')
        clean = head + '    return float(Fraction(Decimal(repr(float(x)))) * Fraction(7, 5))\n'
        assert self._check(tmp_path, monkeypatch, clean) == []
        for body, said in [
                ('    return getcontext().prec\n', "uses 'getcontext' from 'decimal'"),
                ('    setcontext(x)\n    return x\n', "uses 'setcontext' from 'decimal'"),
                ('    with localcontext() as context:\n        return context\n', "uses 'localcontext' from 'decimal'"),
                ('    return Decimal.from_float(x)\n', "uses 'Decimal' from 'decimal'"),
                ('    return Fraction.from_float(x)\n', "uses 'Fraction' from 'fractions'"),
                ('    return decimal.Decimal(x)\n', "uses module 'decimal'"),
                ('    return fractions.Fraction(x)\n', "uses module 'fractions'"),
                ('    return Fraction(Decimal(x)), getcontext()\n', "uses 'getcontext' from 'decimal'")]:
            problems = self._check(tmp_path, monkeypatch, head + body)
            assert any(said in problem for problem in problems), (body, problems)

    def test_the_annotation_of_a_local_is_not_read_and_everything_python_does_evaluate_is(self, tmp_path, monkeypatch):
        """`events: list[Event] = []` inside a function evaluates no annotation (rebalance.splits
        names a module-level type alias so; fix unit D125). What IS evaluated is read as before:
        the value after the `=`, the same alias outside an annotation, and an annotation in a
        class body nested in the function."""
        head = 'import os\nEvent = tuple[int, str]\nstate = 0\ndef f(x):\n'
        for clean in ('    events: list[Event] = []\n    return events\n',
                      '    events: list[Event]\n    events = [x]\n    return events\n',
                      '    where: os.PathLike = x\n    return where\n',
                      '    def inner(y):\n        found: Event = (y, "")\n        return found\n    return inner(x)\n'):
            assert self._check(tmp_path, monkeypatch, head + clean) == [], clean
        for body, said in [
                ('    return Event\n', "reads module-level 'Event'"),
                ('    events: list[Event] = [Event]\n    return events\n', "reads module-level 'Event'"),
                ('    events: list[Event] = [state]\n    return events\n', "reads module-level 'state'"),
                ('    where: str = os.getcwd()\n    return where\n', "uses module 'os'"),
                ('    events: list[Event] = print(x)\n    return events\n', "refers to 'print'"),
                ('    class Local:\n        field: Event = None\n    return Local\n', "reads module-level 'Event'"),
                ('    x.field: Event = 1\n    return x\n', "stores into 'x'")]:
            problems = self._check(tmp_path, monkeypatch, head + body)
            assert any(said in problem for problem in problems), (body, problems)

    def test_an_abstract_class_and_a_dataclasss_declared_fields_are_values_and_their_neighbours_are_not(
            self, tmp_path, monkeypatch):
        """`isinstance(value, Mapping)` and `fields(SomeDataclass)` read nothing but their argument:
        config_findings.config_findings (fix unit D27) needs the first and, through
        gate_decision.coerce_limit, the second. Every other name of the two modules, the modules
        themselves, and anything reached through the two names stay refused."""
        head = ('import collections.abc\nimport dataclasses\n'
                'from collections.abc import Mapping, MutableMapping\n'
                'from dataclasses import asdict, dataclass, fields, make_dataclass, replace\n'
                '@dataclass(frozen=True)\nclass Limits:\n    size: float = 0.1\n'
                'def f(x):\n')
        clean = head + '    return isinstance(x, Mapping) and all(field.name in x for field in fields(Limits))\n'
        assert self._check(tmp_path, monkeypatch, clean) == []
        for body, said in [
                ('    return isinstance(x, MutableMapping)\n', "uses 'MutableMapping' from 'collections.abc'"),
                ('    return Mapping.register(x)\n', "uses 'Mapping' from 'collections.abc'"),
                ('    return fields.__defaults__\n', "uses 'fields' from 'dataclasses'"),
                ('    return replace(x, size=1.0)\n', "uses 'replace' from 'dataclasses'"),
                ('    return asdict(x)\n', "uses 'asdict' from 'dataclasses'"),
                ('    return make_dataclass("Made", ["size"])\n', "uses 'make_dataclass' from 'dataclasses'"),
                ('    return dataclass(x)\n', "uses 'dataclass' from 'dataclasses'"),
                ('    return dataclasses.fields(x)\n', "uses module 'dataclasses'"),
                ('    return isinstance(x, collections.abc.Mapping)\n', "uses module 'collections.abc'"),
                ('    return isinstance(x, Mapping), fields(Limits), replace(x)\n', "uses 'replace' from 'dataclasses'")]:
            problems = self._check(tmp_path, monkeypatch, head + body)
            assert any(said in problem for problem in problems), (body, problems)

    def test_a_helper_in_another_module_is_followed(self, tmp_path, monkeypatch):
        package = tmp_path / 'trader' / 'probe'
        package.mkdir(parents=True)
        (package / 'other.py').write_text('def noisy(x):\n    print(x)\n    return x\n')
        source = 'from trader.probe.other import noisy\ndef f(x):\n    return noisy(x)\n'
        problems = self._check(tmp_path, monkeypatch, source)
        assert any("trader.probe.other.noisy" in problem and "'print'" in problem for problem in problems), problems

    def test_recursion_terminates(self, tmp_path, monkeypatch):
        source = 'def f(x):\n    return g(x)\ndef g(x):\n    return f(x) if x else 0\n'
        assert self._check(tmp_path, monkeypatch, source) == []

    def test_a_missing_function_is_a_problem_not_a_pass(self, tmp_path, monkeypatch):
        assert self._check(tmp_path, monkeypatch, 'X = 1\n', 'gone') == ['trader.probe.case.gone: no such module-level function']
