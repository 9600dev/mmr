"""A value handed to a vendor helper is data in the program it runs (BUG-78).

Two helpers do not go through the CLI: ``_twelvedata_last_close`` and
``_massive_daily_closes`` each run a small Python program with ``python -c`` in
the service virtualenv - inside the container in container mode, outside the
CLI's role gate and the proposal pipeline. ``MMRHelpers.implied_move(symbol,
history_days=...)`` reaches both, with a symbol a model may have taken from text.

Until fix unit U17 the symbol, the look-back and the limit were pasted into the
program's source (``f"...list_aggs('{symbol}', ..., limit={limit})"``): a symbol
that closed the quote, or a look-back that was an expression, ran as Python.

The invariant of record is tests/invariants/test_sdk_script_is_one_program.py:
whatever string is given, the program has the same syntax tree and the string is
in it as ONE string literal. Its controls also fix the shape a repair can have -
the program is the last element of the command line, directly after ``python
-c``, and an ordinary symbol is exactly one string constant of it - so the values
travel INSIDE that element, as literals: one assignment per value in front of a
module-level constant.

This file holds that construction itself:

* read from the helper's SOURCE: every program handed to ``_run_sdk_script`` is
  put together from string literals, module-level string constants and ``repr()``
  of a parameter - no f-string, no ``%``, no ``.format``, nothing else - and the
  two vendor programs end in their constant;
* byte for byte, for any symbol and any look-back and limit whatsoever: the
  program is its constant behind one line per value, and each line is ``NAME =
  <one string literal>`` whose value is the text of what was passed;
* the names a constant reads are exactly the names its helper writes for it;
* through the public helper, a look-back that is not a number is data as well.

What the programs DO when they run - the vendor is asked for exactly the symbol,
the look-back and the limit that were passed, and a string that used to be code
is a ticker - is tests/test_helper_vendor_programs_run.py, which starts them.
"""
from __future__ import annotations

import ast
import asyncio
import builtins
import decimal
import functools

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from agent_surface_harness import HELPERS_PATH, load_helpers, no_role_from_the_shell  # noqa: F401 (fixture)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)

_SETTINGS = settings(max_examples=300, deadline=None)

VENDOR_PROGRAMS = {
    '_twelvedata_last_close': '_TWELVEDATA_LAST_CLOSE_SCRIPT',
    '_massive_daily_closes': '_MASSIVE_DAILY_CLOSES_SCRIPT',
}
RUNNERS = ('_run_sdk_script', '_run_sdk_script_sync')


# --------------------------------------------------------------------------- read from the source

def _source() -> ast.Module:
    return ast.parse(HELPERS_PATH.read_text())


def _bound_names(tree: ast.AST) -> list:
    """Every name the file binds anywhere, once per binding: assignments, loop and
    `with` targets, function and class names, parameters, imports."""
    names = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            names.append(node.id)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.append(node.name)
        elif isinstance(node, ast.arg):
            names.append(node.arg)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            names.extend((alias.asname or alias.name).split('.')[0] for alias in node.names)
        elif isinstance(node, (ast.Global, ast.Nonlocal)):
            names.extend(node.names)
    return names


def _plain_string_constants(tree: ast.Module) -> dict:
    """Module-level ``NAME = "<plain string literal>"``, for names the file binds
    exactly once. (Adjacent literals are one literal to the parser; an f-string,
    a ``%`` or a ``.format`` is not a literal.)"""
    everywhere = _bound_names(tree)
    return {node.targets[0].id: node.value.value for node in tree.body
            if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)
            and isinstance(node.value, ast.Constant) and type(node.value.value) is str
            and everywhere.count(node.targets[0].id) == 1}


def _function_of(tree: ast.Module) -> dict:
    """node -> the function it is written in (the innermost one)."""
    owner = {}
    for function in ast.walk(tree):
        if isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for node in ast.walk(function):
                owner[node] = function                   # the innermost function wins: it is walked last
    return owner


def _programs_handed_over(tree: ast.Module) -> list:
    """(the function, the expression that builds the program) for every call of a
    runner in the file. A program that is first given a name is followed to the
    ONE assignment of that name in its function."""
    handed = []
    for call, function in _function_of(tree).items():
        if not (isinstance(call, ast.Call) and isinstance(call.func, ast.Name) and call.func.id in RUNNERS):
            continue
        program = call.args[0] if call.args else next(k.value for k in call.keywords if k.arg == 'script')
        if isinstance(program, ast.Name):
            assigned = [node.value for node in ast.walk(function)
                        if isinstance(node, ast.Assign) and any(
                            isinstance(target, ast.Name) and target.id == program.id for target in node.targets)]
            others = [node for node in ast.walk(function)
                      if isinstance(node, (ast.AugAssign, ast.AnnAssign, ast.NamedExpr))
                      and isinstance(node.target, ast.Name) and node.target.id == program.id]
            assert len(assigned) == 1 and not others, f'{function.name}: `{program.id}` is not assigned exactly once'
            program = assigned[0]
        handed.append((function, program))
    return handed


def _parameters(function) -> set:
    arguments = function.args
    return {argument.arg for argument in arguments.posonlyargs + arguments.args + arguments.kwonlyargs}


def _is_repr_of_a_parameter(expression: ast.AST, parameters: set) -> bool:
    """``repr(<parameter>)`` or ``repr(str(<parameter>))``, written exactly so."""
    def call_of(node, name):
        return (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == name
                and len(node.args) == 1 and not node.keywords and not isinstance(node.args[0], ast.Starred))

    if not call_of(expression, 'repr'):
        return False
    inner = expression.args[0]
    if call_of(inner, 'str'):
        inner = inner.args[0]
    return isinstance(inner, ast.Name) and inner.id in parameters


def _operands(expression: ast.AST) -> list:
    """The operands of a chain of ``+``, left to right."""
    if isinstance(expression, ast.BinOp) and isinstance(expression.op, ast.Add):
        return _operands(expression.left) + _operands(expression.right)
    return [expression]


def _not_data(expression: ast.AST, parameters: set, constants: dict) -> list:
    """The parts of a program's expression through which something other than text
    written in the file itself, or ``repr()`` of what a caller passed, could
    become source. Empty: there is none."""
    return [ast.unparse(operand) for operand in _operands(expression)
            if not (isinstance(operand, ast.Constant) and type(operand.value) is str)
            and not (isinstance(operand, ast.Name) and operand.id in constants)
            and not _is_repr_of_a_parameter(operand, parameters)]


def test_every_program_is_put_together_from_literals_constants_and_the_repr_of_a_parameter():
    """Every ``_run_sdk_script(...)`` in the helper file, read from its source: the
    program is string literals, module-level string constants and ``repr()`` of a
    parameter (bare, or of ``str(parameter)``), joined with ``+``. An f-string, a
    ``%``, a ``.format``, a parameter pasted between quotes, a call of anything
    else: each is a way for what a caller passes to become source, and none is
    there."""
    tree = _source()
    constants = _plain_string_constants(tree)
    handed = _programs_handed_over(tree)
    assert {function.name for function, _ in handed} >= {*VENDOR_PROGRAMS, 'strategy_provenance'}
    for function, program in handed:
        assert _not_data(program, _parameters(function), constants) == [], (
            f'{function.name} hands `python -c` a program built from more than literals, constants and repr()')


def test_repr_and_str_are_the_builtins():
    """What the test above rests on: nothing in the file is called ``repr`` or
    ``str`` - no function, no parameter, no variable, no import."""
    assert not {'repr', 'str'} & set(_bound_names(_source()))


def test_python_c_is_started_in_one_place_and_that_is_the_runner():
    """And the other thing it rests on: ``-c`` is written in the runner whose calls
    are read above, and once more where a timed-out backtest is ended in the
    container: there it starts `sh` on a constant of the module, and what differs
    from call to call is an argument after it. There is no other route by which a
    program could be started unread."""
    tree = _source()
    written_in = _function_of(tree)
    places = [node for node in ast.walk(tree) if isinstance(node, ast.Constant) and node.value == '-c']
    assert sorted(written_in[node].name for node in places) == ['_end_in_the_container', '_run_sdk_script_sync']
    (ending,) = [node.elts for node in ast.walk(tree) if isinstance(node, ast.List)
                 and any(isinstance(word, ast.Constant) and word.value == 'sh' for word in node.elts)]
    program = ending[[getattr(word, 'value', None) for word in ending].index('-c') + 1]
    assert isinstance(program, ast.Name) and program.id in _plain_string_constants(tree)


@pytest.mark.parametrize('helper', VENDOR_PROGRAMS)
def test_a_vendor_program_ends_in_its_module_level_constant(helper):
    """The program proper is a name bound once, at module level, to a plain string
    literal; what the helper puts in front of it is literals and ``repr(str(...))``
    of its parameters."""
    tree = _source()
    constants = _plain_string_constants(tree)
    (program,) = [program for function, program in _programs_handed_over(tree) if function.name == helper]
    *front, last = _operands(program)
    assert isinstance(last, ast.Name) and last.id == VENDOR_PROGRAMS[helper] and last.id in constants
    assert front and not any(isinstance(operand, ast.Name) for operand in front)    # one constant, and it is last
    ast.parse(constants[last.id])                        # which parses by itself


WRONG_WAYS = {
    'an f-string': 'f"q = c.quote(symbol=\'{symbol}\').as_json()\\n"',
    'an f-string with !r': 'f"q = c.quote(symbol={symbol!r}).as_json()\\n"',
    'a parameter between quotes': '"q = c.quote(symbol=\'" + symbol + "\').as_json()\\n"',
    'a bare str()': '"SYMBOL = " + str(symbol) + "\\n" + _CONSTANT',
    'percent formatting': '"SYMBOL = %r\\n" % symbol + _CONSTANT',
    'format()': '"SYMBOL = {!r}\\n".format(symbol) + _CONSTANT',
    'json.dumps for repr': '"SYMBOL = " + json.dumps(symbol) + "\\n" + _CONSTANT',
    'repr of something that is not a parameter': '"SYMBOL = " + repr(other) + "\\n" + _CONSTANT',
    'a constant that is an f-string': '"SYMBOL = " + repr(str(symbol)) + "\\n" + _FORMATTED',
    'a constant that is bound twice': '"SYMBOL = " + repr(str(symbol)) + "\\n" + _TWICE',
    'a helper that builds it': 'build(symbol)',
    'repr with a second argument': '"SYMBOL = " + repr(str(symbol), 1) + "\\n" + _CONSTANT',
}
RIGHT_WAYS = {
    'repr(str(parameter)) in front of a constant': '"SYMBOL = " + repr(str(symbol)) + "\\n" + _CONSTANT',
    'repr(parameter) between literals': '"name = " + repr(symbol) + "\\n" "print(name)\\n"',
    'a constant alone': '_CONSTANT',
    'a literal alone': '"print(1)\\n"',
}
_A_HELPER_FILE = '''
_CONSTANT = (
    "q = c.quote(symbol=SYMBOL).as_json()\\n"
    "print(q)\\n"
)
other = 'x'
_FORMATTED = f"print({other})\\n"
_TWICE = "print(1)\\n"
_TWICE = "print(2)\\n"


async def helper(symbol):
    script = %s
    return await _run_sdk_script(script, timeout=20)
'''


@pytest.mark.parametrize('way', [*WRONG_WAYS, *RIGHT_WAYS])
def test_the_reading_of_the_source_tells_the_wrong_ways_from_the_right_ones(way):
    """The reader itself, held to a list: each way a value can be pasted into a
    program is found, and the ways that are data are not."""
    tree = ast.parse(_A_HELPER_FILE % {**WRONG_WAYS, **RIGHT_WAYS}[way])
    ((function, program),) = _programs_handed_over(tree)
    found = _not_data(program, _parameters(function), _plain_string_constants(tree))
    assert bool(found) is (way in WRONG_WAYS), found


# --------------------------------------------------------------------------- byte for byte

@functools.lru_cache(maxsize=None)
def _helpers():
    return load_helpers()


def _program(building) -> str:
    """The one program a helper call hands to ``python -c`` - the LAST element of the
    command, directly after ``python -c``."""
    _, fake = _helpers()
    before = len(fake.runs)
    asyncio.run(building)
    (run,) = fake.runs[before:]
    assert run.argv[-3:-1] == ['python', '-c'] and not run.kwargs.get('shell')
    return run.argv[-1]


def _values_in_front_of(program: str, constant: str) -> list:
    """[(name, value)] of the lines in front of ``constant`` - having checked that
    the program ENDS with the constant, byte for byte, and that every line in
    front of it is, by itself, ``NAME = <one string literal>`` and nothing else."""
    assert program.endswith(constant)
    front = program[:len(program) - len(constant)]
    assert front.endswith('\n')
    values = []
    for line in front[:-1].split('\n'):
        (statement,) = ast.parse(line).body
        assert isinstance(statement, ast.Assign) and len(statement.targets) == 1
        target, value = statement.targets[0], statement.value
        assert isinstance(target, ast.Name) and isinstance(value, ast.Constant) and type(value.value) is str
        values.append((target.id, value.value))
    return values


_HOSTILE = [
    "X'); __import__('os').system('id'); ('",
    "X', 1, 'day', '2020-01-01', '2020-01-02')); __import__('os').system('id'); aggs = list(client.list_aggs('X",
    "X').as_json(); __import__('os').system('id'); q = c.quote(symbol='X",
    "1); __import__('os').system('id'); (1", "90\n__import__('os').system('id')", "30+60", "__import__('os').getpid()",
    "O'REILLY", 'BRK B', 'a"b', "a'b", 'a\\', "\\'", "'\\", 'a\nb', '\n', '\r\n', '#', '{symbol}', '{0}', '%s', '%(x)s',
    "'''", '"""', '\x00', '\ud800', '\udfff', ' ', '\x0c', '\x1b[0m', 'SYMBOL', "' + SYMBOL + '", '',
]
_text = st.one_of(st.text(alphabet=st.characters(min_codepoint=0, max_codepoint=0x10FFFF), max_size=40),
                  st.sampled_from(_HOSTILE))
# What can stand where a number is expected: numbers of every kind, text that is a
# number, text that is not, and things that are neither.
_anything = st.one_of(
    _text, st.integers(), st.floats(allow_nan=True, allow_infinity=True), st.booleans(), st.none(),
    st.decimals(allow_nan=False, allow_infinity=False, places=2), st.integers(1, 400).map(str),
    st.lists(st.integers(), max_size=3), st.tuples(st.integers(), _text))


class TestTheProgramIsItsConstantBehindOneLinePerValue:
    @_SETTINGS
    @given(symbol=st.one_of(_text, st.integers(), st.none()), days=_anything, limit=_anything)
    def test_massive_daily_closes(self, symbol, days, limit):
        """Any symbol, any look-back, any limit: the program is the constant, byte for
        byte, behind three lines - and each line holds the TEXT of what was passed
        as one string literal. Nothing is refused, and nothing a caller passes is
        anywhere else in the program."""
        module, _ = _helpers()
        program = _program(module._massive_daily_closes(symbol, days=days, limit=limit))
        assert _values_in_front_of(program, module._MASSIVE_DAILY_CLOSES_SCRIPT) == [
            ('SYMBOL', str(symbol)), ('DAYS', str(days)), ('LIMIT', str(limit))]

    @_SETTINGS
    @given(symbol=st.one_of(_text, st.integers(), st.none()))
    def test_twelvedata_last_close(self, symbol):
        module, _ = _helpers()
        program = _program(module._twelvedata_last_close(symbol))
        assert _values_in_front_of(program, module._TWELVEDATA_LAST_CLOSE_SCRIPT) == [('SYMBOL', str(symbol))]

    @pytest.mark.parametrize('mode', ['host', 'container'])
    @pytest.mark.parametrize('value', _HOSTILE)
    def test_in_both_modes_for_the_strings_that_were_code(self, mode, value):
        """The pinned list, as symbol, look-back and limit at once, from the host and
        through the container (where the command line is also run through path
        translation): the same construction, and the program is still one element."""
        module, fake = load_helpers(mode)
        asyncio.run(module._massive_daily_closes(value, days=value, limit=value))
        asyncio.run(module._twelvedata_last_close(value))
        massive, twelvedata = fake.runs
        for run in (massive, twelvedata):
            assert run.argv[-3:-1] == ['python', '-c'] and not run.kwargs.get('shell')
        assert _values_in_front_of(massive.argv[-1], module._MASSIVE_DAILY_CLOSES_SCRIPT) == [
            ('SYMBOL', value), ('DAYS', value), ('LIMIT', value)]
        assert _values_in_front_of(twelvedata.argv[-1], module._TWELVEDATA_LAST_CLOSE_SCRIPT) == [('SYMBOL', value)]

    def test_the_defaults_and_the_one_bar_call_are_written_as_text_too(self):
        """The two calls the helpers themselves make: the default look-back and limit
        (90 days, 250 bars) and the last-close fallback (10 days, 5 bars)."""
        module, _ = _helpers()
        constant = module._MASSIVE_DAILY_CLOSES_SCRIPT
        assert _values_in_front_of(_program(module._massive_daily_closes('BHP')), constant) == [
            ('SYMBOL', 'BHP'), ('DAYS', '90'), ('LIMIT', '250')]
        assert _values_in_front_of(_program(module._massive_daily_closes('BHP', days=10, limit=5)), constant) == [
            ('SYMBOL', 'BHP'), ('DAYS', '10'), ('LIMIT', '5')]


# --------------------------------------------------------------------------- the constant and its helper agree

def _names_read_and_never_bound(program: str) -> set:
    """The names a program reads that it does not bind itself and that are not
    builtins: what has to be in front of it for it to run."""
    read, bound = set(), set()
    for node in ast.walk(ast.parse(program)):
        if isinstance(node, ast.Name):
            (read if isinstance(node.ctx, ast.Load) else bound).add(node.id)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            bound.update((alias.asname or alias.name).split('.')[0] for alias in node.names)
    return read - bound - set(dir(builtins))


@pytest.mark.parametrize('helper,written', [('_twelvedata_last_close', ['SYMBOL']),
                                            ('_massive_daily_closes', ['SYMBOL', 'DAYS', 'LIMIT'])])
def test_a_constant_reads_exactly_the_names_its_helper_writes(helper, written):
    """A constant is not a program by itself: it reads the values by name. The names
    it reads and never binds are the names of the lines its helper writes - no
    line it does not read, and none missing (which would be a NameError in the
    child, reported as "no data")."""
    module, _ = _helpers()
    constant = getattr(module, VENDOR_PROGRAMS[helper])
    assert _names_read_and_never_bound(constant) == set(written)
    program = _program(getattr(module, helper)('BHP'))
    assert [name for name, _ in _values_in_front_of(program, constant)] == written
    assert _names_read_and_never_bound(program) == set()


# --------------------------------------------------------------------------- through the public helper

def _injected_calls(program: str) -> list:
    return [ast.unparse(node) for node in ast.walk(ast.parse(program))
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'system']


@pytest.mark.parametrize('look_back', ["1); __import__('os').system('id'); (1", "30+60", '90', 90, 90.5,
                                       decimal.Decimal('90'), None, True])
def test_through_implied_move_the_look_back_is_data_in_the_command_and_in_the_program(monkeypatch, look_back):
    """``implied_move(symbol, history_days=...)`` with both vendor keys set: the
    look-back goes to the CLI as one argument and to the Massive program as one
    string literal - a number, text that is a number, text that is Python."""
    monkeypatch.setenv('MASSIVE_API_KEY', 'not-a-key')
    monkeypatch.setenv('TWELVEDATA_API_KEY', 'not-a-key')
    module, fake = load_helpers()
    asyncio.run(module.MMRHelpers.implied_move('BHP', dte=2, history_days=look_back))
    programs = [run.program for run in fake.runs if '-c' in run.argv]
    assert len(programs) == 3                            # a last close from each vendor, then the history
    assert all(_injected_calls(program) == [] for program in programs)
    massive, twelvedata = module._MASSIVE_DAILY_CLOSES_SCRIPT, module._TWELVEDATA_LAST_CLOSE_SCRIPT
    assert _values_in_front_of(programs[0], massive) == [('SYMBOL', 'BHP'), ('DAYS', '10'), ('LIMIT', '5')]
    assert _values_in_front_of(programs[1], twelvedata) == [('SYMBOL', 'BHP')]
    assert _values_in_front_of(programs[2], massive) == [
        ('SYMBOL', 'BHP'), ('DAYS', str(look_back)), ('LIMIT', '250')]
    queries = [run.cli_argv for run in fake.runs if 'trader.mmr_cli' in run.argv and 'query' in run.cli_argv]
    assert queries[-1][-2:] == ['--days', str(look_back)]
