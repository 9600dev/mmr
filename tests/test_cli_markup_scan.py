"""The command line prints text it did not write as TEXT: a scan of its source (BUG-353).

``trader/mmr_cli.py`` prints through a console library that reads words in
square brackets as formatting. A value the command line did not compose - a
refusal from trader_service, a broker message, an exception, a proposal's
stored text, a log line, a file path, a headline - that reaches the console
inside a markup string loses every "[lower-case ...]" part, and one "[/...]"
makes the print itself raise, which ended the command (and, in the
interactive prompt, the session).

The rule this file holds, over the module's syntax tree (no import of the
project, nothing is run):

  A. an f-string that carries a closing tag ("[/red]", "[/]") interpolates
     only values that are numbers, MMR's own words, or escaped;
  B. a ``console.print(...)`` argument is such a value, a renderable built in
     the same function (a Table, a Panel, a Text ...), or it is flagged - an
     f-string with no tag at all is still read as markup;
  C. a table row built outside the three table helpers (``add_row``) is made
     of such values only: a table cell is read as markup like any printed line.

"MMR's own words" is decided from the source and from nothing else: a literal;
a name every binding of which, in its function, is such a value; a number
format; a call of one of the functions listed in ``OWN_WORDS_CALLS``. A
parameter, a loop variable, an attribute, a subscript of something received,
an exception: none of those is known, and each has to pass through
``rich.markup.escape`` (or be printed with ``_print_words`` / a ``Text``).

What it does NOT see: a table title, a Panel's body handed over as a name
built elsewhere, a string assembled in another function and returned.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import Dict, List, NamedTuple, Optional, Sequence, Set

CLI_SOURCE = Path(__file__).resolve().parent.parent / 'trader' / 'mmr_cli.py'

#: A closing tag in the literal part of an f-string: the string is markup.
_CLOSING_TAG = re.compile(r'\[/[a-z #@_]*\]')
#: A format spec that can only be applied to a number or a date.
_NUMBER_SPEC = re.compile(r'[dfgGeE%xXobn,]$')

#: Calls whose result holds no foreign text read as markup: numbers, dates,
#: the escape itself, and the module's own formatters (each reads a number or
#: one of MMR's own words and returns MMR's own words or markup).
OWN_WORDS_CALLS = frozenset({
    'escape', 'len', 'int', 'float', 'round', 'abs', 'sum', 'bool', 'range',
    'figure_in_full', '_size_in_full', '_price_in_full', '_signed_in_full', '_amount_text', '_outcome_markup', '_market_session_label',
    '_fmt', '_fmt_price', '_fmt_volume', '_fmt_time', '_fmt_financial_value',
    # "This is markup, on purpose": the caller answers for what it wraps.
    '_Markup',
    # Composes the recovery lines of `mmr status` as markup and escapes what it
    # is given (its own tagged strings are held by rule A).
    'gateway_recovery_status_lines',
    # The same, for the execution journal's line of `mmr status`: it colours
    # its own heading and escapes the service's words (the journal's `error`).
    # Held where it runs by tests/test_cli_foreign_text_printed.py.
    'execution_journal_status_lines',
    # Integration, batch 12: two more of the same kind, added to `mmr status`
    # by units built beside this scan (C97, BUG-195: the configuration in
    # force; C98, BUG-250: failed self-checks). Each composes its own coloured
    # heading and passes every word it was given through ``escape`` (read in
    # the source when they met this scan: `{escape(said)}` /
    # `{escape(filter_row[1])}` and nothing else interpolated beside a colour
    # name the function itself chose - rule A holds those strings). Printed in
    # `_dispatch` through the loop variable `line`, which the journal's and the
    # recovery lines share: unlisted, they made all four prints read as foreign.
    'configuration_status_lines',
    'failed_self_check_lines',
})
#: Methods whose result is a number or a date text whatever the receiver.
_NUMBER_METHODS = frozenset({'strftime', 'isoformat', 'total_seconds', 'count', 'timestamp'})
#: Methods that return the receiver's own characters: own words stay own words.
_SAME_TEXT_METHODS = frozenset({
    'upper', 'lower', 'title', 'strip', 'lstrip', 'rstrip', 'capitalize',
    'ljust', 'rjust', 'center', 'replace', 'format', 'removeprefix', 'removesuffix',
})
#: Constructors of things the console draws itself (never parsed as markup
#: at the print call: what they hold is checked where they are built).
RENDERABLES = frozenset({
    'Table', 'Panel', 'Text', 'Group', 'Columns', 'Markdown', 'Syntax', 'Rule',
    'Padding', 'Align', 'Tree', 'Pretty', '_Text', '_RTable', 'RichTable', '_RPanel',
    '_build_portfolio_cards', 'render_depth_table', '_cell', '_helper_cell',
    # A table built where it is printed, or its own cells as lines of ``Text``.
    '_fitted',
    # `backtests list`: a metric as a coloured ``Text``. It was a second,
    # three-argument `_cell` inside `_handle_backtests` and passed here under
    # that name while it made the module's `_cell` unreachable in the rest of
    # the function (tests/test_cli_backtests_text.py).
    '_metric_cell',
})
#: The helpers that draw a text value as text (rule C does not apply inside).
TABLE_HELPERS = frozenset({'print_df', 'print_dict', 'print_list'})

#: Functions whose tagged f-string is NOT printed, with the reason. Rule A
#: does not apply inside them.
NOT_A_PRINT = {
    # Asks whether the print as it WAS - the words read as markup - would have
    # raised: `approve --all` still ends where it always ended (decision 116
    # is open). Escaping the words here would make that batch go on.
    '_markup_could_not_print',
}

_UNKNOWN = object()


class Site(NamedTuple):
    function: str
    line: int
    rule: str
    expression: str

    def __str__(self) -> str:
        return f'{self.function}:{self.line} [{self.rule}] {self.expression}'


class _Scope:
    """The bindings of one function (or of the module), with its parent."""

    def __init__(self, name: str, parent: Optional['_Scope']):
        self.name = name
        self.parent = parent
        self.bindings: Dict[str, List[object]] = {}

    def bind(self, name: str, value: object) -> None:
        self.bindings.setdefault(name, []).append(value)

    def lookup(self, name: str) -> Optional[List[object]]:
        scope: Optional[_Scope] = self
        while scope is not None:
            if name in scope.bindings:
                return scope.bindings[name]
            scope = scope.parent
        return None


def _bind_target(scope: _Scope, target: ast.AST, value: object) -> None:
    if isinstance(target, ast.Name):
        scope.bind(target.id, value)
    elif isinstance(target, (ast.Tuple, ast.List)):
        for element in target.elts:
            _bind_target(scope, element, _UNKNOWN)
    elif isinstance(target, ast.Starred):
        _bind_target(scope, target.value, _UNKNOWN)


def _collect(scope: _Scope, body: Sequence[ast.AST], scopes: Dict[ast.AST, _Scope]) -> None:
    """Record every binding made in ``body`` (not inside nested functions,
    which get a scope of their own) and which scope each node lies in."""
    for statement in body:
        for node in _walk_same_scope(statement):
            scopes[node] = scope
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
                inner = _Scope(getattr(node, 'name', '<lambda>'), scope)
                arguments = node.args
                for argument in (*arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs,
                                 *filter(None, (arguments.vararg, arguments.kwarg))):
                    inner.bind(argument.arg, _UNKNOWN)
                inner_body = node.body if isinstance(node.body, list) else [node.body]
                _collect(inner, inner_body, scopes)
            elif isinstance(node, ast.ClassDef):
                _collect(_Scope(node.name, scope), node.body, scopes)
            elif isinstance(node, ast.Assign):
                for target in node.targets:
                    _bind_target(scope, target, node.value)
            elif isinstance(node, ast.AnnAssign) and node.value is not None:
                _bind_target(scope, node.target, node.value)
            elif isinstance(node, ast.AugAssign):
                _bind_target(scope, node.target, node.value)
            elif isinstance(node, ast.NamedExpr):
                _bind_target(scope, node.target, node.value)
            elif isinstance(node, (ast.For, ast.AsyncFor, ast.comprehension)):
                # one name over an iterable: it holds what the iterable holds
                _bind_target(scope, node.target, node.iter if isinstance(node.target, ast.Name) else _UNKNOWN)
            elif isinstance(node, (ast.With, ast.AsyncWith)):
                for item in node.items:
                    if item.optional_vars is not None:
                        _bind_target(scope, item.optional_vars, _UNKNOWN)
            elif isinstance(node, ast.ExceptHandler) and node.name:
                scope.bind(node.name, _UNKNOWN)
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                for alias in node.names:
                    scope.bind((alias.asname or alias.name).split('.')[0], _UNKNOWN)
            elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                  and node.func.attr in ('append', 'extend', 'insert', 'add')
                  and isinstance(node.func.value, ast.Name) and node.args):
                # ``parts.append(x)``: the list holds x from here on.
                scope.bind(node.func.value.id, node.args[-1])


def _walk_same_scope(node: ast.AST):
    """``ast.walk`` that does not descend into a nested function or class."""
    yield node
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda, ast.ClassDef)):
        return
    for child in ast.iter_child_nodes(node):
        yield from _walk_same_scope(child)


def _spec_text(value: ast.FormattedValue) -> Optional[str]:
    """The literal tail of a format spec; None when there is no spec."""
    if value.format_spec is None:
        return None
    parts = value.format_spec.values                      # type: ignore[attr-defined]
    if parts and not isinstance(parts[-1], ast.Constant):
        return 'f'                                        # ``{v:,.{places}f}``: a number format
    return ''.join(str(part.value) for part in parts if isinstance(part, ast.Constant))


def _is_number_format(value: ast.FormattedValue) -> bool:
    spec = _spec_text(value)
    return bool(spec) and (bool(_NUMBER_SPEC.search(spec)) or spec.startswith('%'))


class _Judge:
    def __init__(self, scopes: Dict[ast.AST, _Scope]):
        self.scopes = scopes

    def own(self, node: object, scope: _Scope, seen: Set[str]) -> bool:
        """Whether ``node`` can only hold a number, MMR's own words or escaped text."""
        if node is _UNKNOWN or node is None:
            return False
        if isinstance(node, ast.Constant):
            return True
        if isinstance(node, ast.JoinedStr):
            return all(self.own(part, scope, seen) for part in node.values)
        if isinstance(node, ast.FormattedValue):
            return _is_number_format(node) or self.own(node.value, scope, seen)
        if isinstance(node, ast.IfExp):
            return self.own(node.body, scope, seen) and self.own(node.orelse, scope, seen)
        if isinstance(node, ast.BoolOp):
            return all(self.own(value, scope, seen) for value in node.values)
        if isinstance(node, ast.BinOp):
            if isinstance(node.op, (ast.Add, ast.Mod, ast.Mult)):
                return self.own(node.left, scope, seen) and self.own(node.right, scope, seen)
            return True                                   # arithmetic: a number
        if isinstance(node, (ast.UnaryOp, ast.Compare)):
            return True
        if isinstance(node, (ast.List, ast.Tuple, ast.Set)):
            return all(self.own(element, scope, seen) for element in node.elts)
        if isinstance(node, ast.Dict):
            return all(self.own(part, scope, seen) for part in (*node.keys, *node.values) if part is not None)
        if isinstance(node, (ast.ListComp, ast.GeneratorExp, ast.SetComp)):
            return self.own(node.elt, scope, seen)
        if isinstance(node, ast.Starred):
            return self.own(node.value, scope, seen)
        if isinstance(node, ast.Name):
            if node.id in ('True', 'False', 'None'):
                return True
            bindings = scope.lookup(node.id)
            if bindings is None:
                return False
            if node.id in seen:
                return True                               # ``x += ...``: judged by its other bindings
            return all(self.own(value, scope, seen | {node.id}) for value in bindings)
        if isinstance(node, ast.Subscript):
            if isinstance(node.slice, ast.Slice) or isinstance(node.value, ast.Name):
                return self.own(node.value, scope, seen)  # a slice of own words; an entry of an own table
            return False
        if isinstance(node, ast.Call):
            function = node.func
            if isinstance(function, ast.Name):
                if function.id in OWN_WORDS_CALLS:
                    return True
                if function.id in ('str', 'repr', 'sorted', 'list', 'tuple', 'min', 'max'):
                    return all(self.own(argument, scope, seen) for argument in node.args)
                return False
            if isinstance(function, ast.Attribute):
                if function.attr in _NUMBER_METHODS:
                    return True
                if function.attr == 'join':
                    return (self.own(function.value, scope, seen)
                            and all(self.own(argument, scope, seen) for argument in node.args))
                if function.attr in _SAME_TEXT_METHODS:
                    return (self.own(function.value, scope, seen)
                            and all(self.own(argument, scope, seen) for argument in node.args))
                if function.attr == 'get' and isinstance(function.value, (ast.Name, ast.Dict)):
                    # an entry of a table of own words, or its (own) default
                    return (self.own(function.value, scope, seen)
                            and all(self.own(argument, scope, seen) for argument in node.args[1:]))
            return False
        return False

    def renderable(self, node: ast.AST, scope: _Scope, seen: Set[str]) -> bool:
        """Whether ``node`` is something the console draws itself."""
        if isinstance(node, ast.Call):
            function = node.func
            name = function.id if isinstance(function, ast.Name) else getattr(function, 'attr', '')
            if name in RENDERABLES or name in ('render_str', 'from_markup', 'assemble'):
                return True
        if isinstance(node, ast.Name) and node.id not in seen:
            bindings = scope.lookup(node.id)
            return bool(bindings) and all(
                value is not _UNKNOWN and (self.renderable(value, scope, seen | {node.id})   # type: ignore[arg-type]
                                           or self.own(value, scope, seen | {node.id}))
                for value in bindings)
        if isinstance(node, ast.IfExp):
            return all(self.renderable(branch, scope, seen) or self.own(branch, scope, seen)
                       for branch in (node.body, node.orelse))
        return False


def _unsafe_values(judge: _Judge, string: ast.JoinedStr, scope: _Scope) -> List[ast.FormattedValue]:
    found = []
    for part in string.values:
        if isinstance(part, ast.Constant):
            continue
        assert isinstance(part, ast.FormattedValue)
        if not judge.own(part, scope, set()):
            # (also where the value is the NAME of a style - ``[{colour}]``:
            # that cannot be escaped, so it has to be one of MMR's own.)
            found.append(part)
    return found


def _function_names(tree: ast.Module) -> Dict[ast.AST, str]:
    names: Dict[ast.AST, str] = {}

    def visit(node: ast.AST, current: str) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                inner = child.name if current == '<module>' else f'{current}.{child.name}'
                names[child] = inner
                visit(child, inner)
            else:
                names[child] = current
                visit(child, current)

    visit(tree, '<module>')
    return names


def scan(source: str, _nodes: Optional[list] = None) -> List[Site]:
    """Every place in ``source`` that breaks rule A, B or C, in file order.
    (``_nodes``, for a tool: receives ``(rule, expression node, enclosing
    FormattedValue or None, the call or string it was found in, its scope)``.)"""
    tree = ast.parse(source)
    scopes: Dict[ast.AST, _Scope] = {}
    module = _Scope('<module>', None)
    _collect(module, tree.body, scopes)
    judge = _Judge(scopes)
    where = _function_names(tree)
    sites: List[Site] = []
    reported: Set[int] = set()

    def report(node: ast.AST, rule: str, expression: ast.AST, value: Optional[ast.FormattedValue] = None) -> None:
        if id(expression) in reported:
            return
        reported.add(id(expression))
        if _nodes is not None:
            _nodes.append((rule, expression, value, node, scopes.get(node, module)))
        sites.append(Site(where.get(node, '<module>'), getattr(expression, 'lineno', node.lineno),  # type: ignore[attr-defined]
                          rule, ast.unparse(expression)))

    def check_string(node: ast.AST, string: ast.JoinedStr, rule: str) -> None:
        for value in _unsafe_values(judge, string, scopes.get(string, module)):
            report(node, rule, value.value, value)

    def check_argument(call: ast.Call, argument: ast.AST, rule: str) -> None:
        scope = scopes.get(call, module)
        if isinstance(argument, ast.JoinedStr):
            check_string(call, argument, rule)
        elif isinstance(argument, ast.BinOp) and isinstance(argument.op, ast.Add):
            check_argument(call, argument.left, rule)
            check_argument(call, argument.right, rule)
        elif isinstance(argument, ast.IfExp):
            check_argument(call, argument.body, rule)
            check_argument(call, argument.orelse, rule)
        elif not (judge.own(argument, scope, set()) or judge.renderable(argument, scope, set())):
            report(call, rule, argument)

    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            receiver = node.func.value
            if (node.func.attr == 'print' and isinstance(receiver, ast.Name) and receiver.id == 'console'
                    and not any(keyword.arg == 'markup' and isinstance(keyword.value, ast.Constant)
                                and keyword.value.value is False for keyword in node.keywords)):
                for argument in node.args:
                    check_argument(node, argument, 'B: printed')
            elif node.func.attr == 'add_row' and where.get(node, '').split('.')[0] not in TABLE_HELPERS:
                for argument in node.args:
                    check_argument(node, argument, 'C: table cell')
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            literal = ''.join(str(part.value) for part in node.values if isinstance(part, ast.Constant))
            if _CLOSING_TAG.search(literal) and where.get(node, '').split('.')[0] not in NOT_A_PRINT:
                check_string(node, node, 'A: between tags')
    sites.sort(key=lambda site: site.line)
    return sites


# ---------------------------------------------------------------------------
# the scan itself is held to what it must find and what it must leave alone
# ---------------------------------------------------------------------------

def _found(body: str) -> List[str]:
    return [site.expression for site in scan(body)]


def test_the_scan_finds_a_foreign_value_between_tags():
    assert _found("def f(result):\n    console.print(f'[red]Error: {result.error}[/red]')\n") == ['result.error']


def test_the_scan_finds_a_foreign_value_in_a_print_without_any_tag():
    assert _found("def f(reason):\n    console.print(f'  rejection_reason: {reason}')\n") == ['reason']


def test_the_scan_finds_a_foreign_value_in_a_table_cell():
    assert _found("def f(table, k, v):\n    table.add_row(str(k), f'{v}')\n") == ['str(k)', 'v']


def test_the_scan_finds_a_markup_line_assembled_before_it_is_printed():
    assert _found("def f(p, details):\n    details.append(f'[dim]\\\\[untrusted] {p.reasoning}[/dim]')\n") == ['p.reasoning']


def test_the_scan_finds_a_name_one_of_whose_bindings_is_foreign():
    body = ("def f(ex, ok):\n"
            "    msg = 'fine'\n"
            "    if not ok:\n"
            "        msg = f'failed: {ex}'\n"
            "    console.print(f'[red]{msg}[/red]')\n")
    assert _found(body) == ['msg']


def test_the_scan_accepts_escaped_text_numbers_own_words_and_renderables():
    body = ("def f(result, qty, ok, rows):\n"
            "    colour = 'green' if ok else 'red'\n"
            "    verb = 'Would close' if ok else 'Closed'\n"
            "    mark = f'[{colour}]x[/{colour}]'\n"
            "    parts = []\n"
            "    parts.append(f'bid {qty:g}')\n"
            "    table = Table(title='t')\n"
            "    table.add_row(escape(str(result.error)), f'{qty:,.2f}', mark, '[dim]-[/dim]')\n"
            "    console.print(table)\n"
            "    console.print(f'[{colour}]{verb} {escape(str(result.error))} {qty:.0f} {len(rows)}[/{colour}]')\n"
            "    console.print(f'[dim]{\" / \".join(parts)}[/dim] {_size_in_full(qty)}')\n"
            "    console.print(result.text, markup=False)\n")
    assert _found(body) == []


def test_the_scan_does_not_take_a_parameter_a_loop_variable_or_an_exception_for_own_words():
    body = ("def f(name, rows):\n"
            "    for row in rows:\n"
            "        console.print(f'[dim]{row}[/dim]')\n"
            "    try:\n"
            "        pass\n"
            "    except Exception as ex:\n"
            "        console.print(f'[red]{ex}[/red]')\n"
            "    console.print(f'[bold]{name}[/bold]')\n")
    assert _found(body) == ['row', 'ex', 'name']


def test_the_scan_does_not_look_inside_the_three_table_helpers():
    assert _found("def print_dict(d):\n    for k, v in d.items():\n        table.add_row(k, v)\n") == []


def test_the_scan_accepts_a_loop_over_own_words_and_a_table_of_own_words_with_an_escaped_default():
    body = ("def f(status):\n"
            "    for label in ('Daily', 'Total'):\n"
            "        console.print(f'[bold]{label}[/bold]')\n"
            "    cell = {'pass': '[green]pass[/green]'}.get(status, escape(str(status)))\n"
            "    table.add_row(cell)\n")
    assert _found(body) == []
    assert _found(body.replace('escape(str(status))', 'status')) == ['cell']


def test_the_one_tagged_string_that_is_not_printed_still_reads_its_words_as_markup():
    """`approve --all` ends at a report the console could not print as markup, as
    it always did (BUG-353 condition (a)): the probe for that must not escape."""
    tree = ast.parse(CLI_SOURCE.read_text())
    probe = next(node for node in tree.body
                 if isinstance(node, ast.FunctionDef) and node.name == '_markup_could_not_print')
    assert "render(f'[{style}]{message}[/{style}]')" in ast.unparse(probe)
    assert NOT_A_PRINT == {'_markup_could_not_print'}


# ---------------------------------------------------------------------------
# the rule, over the command line's source
# ---------------------------------------------------------------------------

def test_the_command_line_prints_no_foreign_value_as_markup():
    sites = scan(CLI_SOURCE.read_text())
    assert not sites, (
        f'{len(sites)} place(s) in trader/mmr_cli.py put a value the command line did not write into console '
        f'markup. Pass it through rich.markup.escape (escape(str(value))), or print the line with '
        f'_print_words:\n  ' + '\n  '.join(str(site) for site in sites))
