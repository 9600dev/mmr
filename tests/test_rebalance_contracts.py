"""The deal contract on ``sdk_gateway.price_from_snapshot``: what it says, that it is live, that it bites.

The contract states what is true of the function, in terms of ``sdk_gateway._price`` (a finite
number above zero that is not ib_async's unset sentinel):

    the result is None or above zero;  no snapshot, no price;
    a last trade that is a price IS the price;  a snapshot that holds a price is never refused;
    the result is None or a finite number that is not the unset sentinel (the fifth, decision 70 /
    BUG-159: until then the function returned the sentinel, or infinity for a quote of two).

CrossHair runs it (``scripts/crosshair_check.py``) and comes back clean, but that says little here: the
argument is a ``Mapping[str, Any]``, and within its budget CrossHair explores snapshots of ONE key. It
finds a one-key counterexample in seconds and does not find "the close returned although there is a
last trade", which needs two. So the clauses are exercised directly below - each against the answer a
wrong implementation would give - and the function is called under contract on every snapshot the
property tests generate, the unset sentinel included (``tests/test_rebalance_price_source.py``).

One decorator on the function was not a postcondition and was a DEFECT, pinned here (NEW-WP-16-1)
until the contract fix R-01 took it off (commit 589c5949): the package had put ``@deal.has()`` on it.
deal enforces "no side effects" by REPLACING ``sys.stdout``, ``sys.stderr`` and ``socket.socket`` for
the whole process while the decorated call runs, so for that stretch every other thread of the process
lives where a socket cannot be opened and a log line written through a handler that looks the stream up
when it writes raises into the code that logged (measured on this repository's kernel, 2026-12-10).
That is why the rule for contracts here is ``deal.pre`` / ``deal.ensure`` / ``deal.safe`` and never
``deal.has()`` or ``deal.pure`` (CLAUDE.md, "The contract rule for code that runs inside a service"),
and why R-01 removed every such marker from ``trader/``. This file used to pin the marker as wanted -
"marked free of side effects", exactly one ``Has`` contract, ``SilentContractError`` for a field whose
conversion prints - so that taking it off failed two tests here, two rules of the allowlist and one
case of its evasion bench. It then stated what is right as strict xfails, which expired when the marker
went and for no other change - they are plain tests now - and the tests that held it in place hold
only what is true either way.

The same kind of marker reached the planner from outside the package (NEW-WP-16-2, in
``tests/test_rebalance_holdings_clamp.py``): ``plan.reconcile_holdings`` calls the kernel's
``order_math.reducible_quantity`` - ``@deal.has()`` and ``@deal.pure`` until R-01 (commit 4b463ed0) -
once for every name the journal holds. What bounded the harm of both is stated at the end of this
file, and still holds: the process the rebalancer runs in has ONE Python thread, the production SDK
client included.
"""
from __future__ import annotations

import ast
import math
import socket
import sys
import threading
from pathlib import Path

import deal
import pytest
from deal import introspection
from hypothesis import given, settings, strategies as st

from trader.rebalance.sdk_gateway import price_from_snapshot

PACKAGE = Path(__file__).resolve().parents[1] / 'trader' / 'rebalance'

NAN = float('nan')
UNSET = sys.float_info.max

POSITIVE = 'a price is never zero, negative or NaN'
NO_SNAPSHOT = 'no snapshot, no price'
LAST_WINS = 'a last trade that is a price IS the price, whatever the quote and the close say'
NEVER_REFUSED = 'a snapshot that holds a price is never refused'
FINITE = "a price is a finite number, and never ib_async's unset sentinel"


def _clauses() -> dict:
    return {contract.message: contract for contract in introspection.get_contracts(price_from_snapshot)
            if isinstance(contract, introspection.Ensure)}


def test_the_function_carries_five_postconditions_and_nothing_that_patches_the_process():
    """No ``deal.has()``: at runtime that marker replaces standard output, standard error and the socket
    class for the WHOLE process while the function runs, so a log line or a socket in another thread
    raises (tests/invariants/test_contracts_leave_the_process_alone.py). That the function does no I/O
    is read from its source instead."""
    contracts = list(introspection.get_contracts(price_from_snapshot))
    assert set(_clauses()) == {POSITIVE, NO_SNAPSHOT, LAST_WINS, NEVER_REFUSED, FINITE}
    assert sum(isinstance(contract, introspection.Has) for contract in contracts) == 0
    assert len(contracts) == 5                       # no precondition and no `raises`: no input is refused


def test_a_snapshot_field_that_writes_while_it_is_converted_is_priced_like_any_other(capsys):
    """With the marker, a field whose own conversion to a number wrote to a stream raised
    ``deal.SilentContractError`` where the undecorated function priced it. The contract no longer
    changes what the function answers for any input - and leaves the streams alone."""

    class Converts:
        def __init__(self, noisily: bool):
            self.noisily = noisily

        def __float__(self) -> float:
            if self.noisily:
                print('converting')
            return 101.0

    import socket
    import sys

    before = (socket.socket, sys.stdout, sys.stderr)
    assert price_from_snapshot({'last': Converts(noisily=False), 'close': 90.0}) == 101.0
    assert price_from_snapshot({'last': Converts(noisily=True), 'close': 90.0}) == 101.0
    assert 'converting' in capsys.readouterr().out
    assert (socket.socket, sys.stdout, sys.stderr) == before


def test_the_function_carries_five_postconditions_and_refuses_no_input():
    contracts = list(introspection.get_contracts(price_from_snapshot))
    assert set(_clauses()) == {POSITIVE, NO_SNAPSHOT, LAST_WINS, NEVER_REFUSED, FINITE}
    beside_them = [type(contract).__name__ for contract in contracts if not isinstance(contract, introspection.Ensure)]
    # No precondition and no `raises`: no input is refused. The one thing there could be beside the five
    # postconditions was the purity marker - there was one until R-01 (589c5949): the defect that was
    # pinned below.
    assert len(contracts) - len(beside_them) == 5 and beside_them in ([], ['Has'])


# ---------------------------------------------------------------------------
# NEW-WP-16-1: the purity marker patched the process
# ---------------------------------------------------------------------------

# The decorator was taken off by the contract fix R-01 (589c5949), and the four strict xfails that
# carried this finding as their reason expired together: they are plain tests below. The finding was:
# @deal.has() on price_from_snapshot made deal replace sys.stdout, sys.stderr and socket.socket for the
# whole process while each snapshot was priced, against the project rule that a contract is deal.pre /
# ensure / safe and never has() or pure. SPELLED_AND_NOT_ALLOWED and PINNED_ON in
# tests/test_rebalance_allowlist.py were NOT emptied with the markers: that file's lists still leave
# the one spelling out of what they compare, so the decorator put back is red HERE - in the two tests
# above and the four that were markers - and not there.
ALL_THREE = {'last': 101.0, 'bid': 99.0, 'ask': 100.0, 'close': 90.0}


def replaced_during(function, arguments=(), keywords=None) -> list[str]:
    """Which of the three process-wide names were not the real ones at some point of the call: the
    calling thread looks at them at every Python call and return inside it (``sys.setprofile``)."""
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
        function(*arguments, **(keywords or {}))
    finally:
        sys.setprofile(previous)
    return sorted(seen)


def test_the_watcher_sees_a_replacement_when_there_is_one_and_none_when_there_is_not():
    """The instrument itself, on three functions of this file's own."""
    @deal.has()
    def patched(x):
        return x + 1

    @deal.ensure(lambda _: _.result > _.x)
    def contracted(x):
        return x + 1

    def plain(x):
        return x + 1

    assert replaced_during(patched, (1,)) == ['socket.socket', 'sys.stderr', 'sys.stdout']
    assert replaced_during(contracted, (1,)) == [] and replaced_during(plain, (1,)) == []
    assert replaced_during(patched, keywords={'x': 1}) == ['socket.socket', 'sys.stderr', 'sys.stdout']


# NEW-WP-16-1: a strict xfail until the contract fix R-01 (589c5949) took @deal.has() off price_from_snapshot.
def test_pricing_a_snapshot_leaves_the_process_streams_and_the_socket_class_alone():
    assert replaced_during(price_from_snapshot, (ALL_THREE,)) == []


# NEW-WP-16-1: a strict xfail until the contract fix R-01 (589c5949) took @deal.has() off price_from_snapshot.
def test_the_function_carries_no_contract_that_patches_the_process():
    kinds = [type(contract).__name__ for contract in introspection.get_contracts(price_from_snapshot)]
    assert 'Has' not in kinds


def _is_deal(module: str | None) -> bool:
    return module == 'deal' or (module or '').startswith('deal.')


def _names_a_patching_decorator(tree: ast.AST) -> list[str]:
    """`has` / `pure` read off `deal` or taken from it by name - `deal` under EVERY name the module binds
    it, or a part of it, to. Until the verifier of the follow-up this looked for the literal name `deal`:
    `import deal as _contracts` and `@_contracts.has()` on a second function was a marker it did not see.
    A marker spelled plainly reads `deal.has`; through any other name, `deal.has as <what is written>`."""
    bound = {'deal'}                                         # every name of the module that is deal's
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            bound |= {alias.asname or alias.name.split('.')[0] for alias in node.names if _is_deal(alias.name)}
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and _is_deal(node.module):
            bound |= {alias.asname or alias.name for alias in node.names}      # a sub-module, or a decorator
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in ('has', 'pure'):
            root = node.value
            while isinstance(root, ast.Attribute):           # deal._decorators.has
                root = root.value
            if isinstance(root, ast.Name) and root.id in bound:
                plain, written = f'deal.{node.attr}', ast.unparse(node)
                found.append(f'{node.lineno} {plain}' + ('' if written == plain else f' as {written}'))
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and _is_deal(node.module):
            found += [f'{node.lineno} from {node.module} import {alias.name}' for alias in node.names
                      if alias.name in ('has', 'pure', '*')]
    return sorted(found, key=lambda where: int(where.split()[0]))


def test_the_scan_for_a_patching_decorator_finds_each_way_of_spelling_one():
    spelled = ('import deal\nfrom deal import pure, ensure\n\n@deal.has()\n@deal.pure\n@deal.ensure(lambda _: True)\n'
               '@deal.safe\ndef f(x):\n    return x.has(x.pure)\n')
    assert _names_a_patching_decorator(ast.parse(spelled)) == [
        '2 from deal import pure', '4 deal.has', '5 deal.pure']


@pytest.mark.parametrize('source, found', [
    # the verifier's: deal imported a second time under another name, and a second marker through it
    ('import deal\nimport deal as _contracts\n\n@_contracts.has()\ndef _num(value):\n    return value\n\n'
     '@deal.has()\ndef price(snap):\n    return snap\n', ['4 deal.has as _contracts.has', '8 deal.has']),
    ('import deal as _contracts\n\n@_contracts.pure\ndef f(x):\n    return x\n', ['3 deal.pure as _contracts.pure']),
    # a part of deal under a name, a decorator under a name, everything at once, an import inside a function
    ('import deal._runtime as d\n\n@d.has()\ndef f(x):\n    return x\n', ['3 deal.has as d.has']),
    ('import deal\n\n@deal._runtime.has()\ndef f(x):\n    return x\n', ['3 deal.has as deal._runtime.has']),
    ('from deal import _runtime as d\n\nf = d.pure(len)\n', ['3 deal.pure as d.pure']),
    ('from deal import has as _free, ensure\n\n@_free()\ndef f(x):\n    return x\n', ['1 from deal import has']),
    ('from deal._runtime import has\n', ['1 from deal._runtime import has']),
    ('from deal import *\n\n@has()\ndef f(x):\n    return x\n', ['1 from deal import *']),
    ('def f(x):\n    import deal as inner\n    return inner.has()(x)\n', ['3 deal.has as inner.has']),
    # and what is not deal's is not found: another module under that name, a value with such members
    ('import contracts as _contracts\nimport dealer\n\n@_contracts.has()\n@dealer.pure\ndef f(x):\n'
     '    return x.has(x.pure)\n', []),
    ('import deal\n\n@deal.ensure(lambda _: _.result.has)\n@deal.safe\ndef f(x):\n    return x\n', []),
])
def test_the_scan_follows_deal_under_every_name_a_module_binds_it_to(source, found):
    assert _names_a_patching_decorator(ast.parse(source)) == found


def _spelled_in_the_package() -> list[tuple[str, str]]:
    """(module, spelling) for every patching decorator the package names, a line number aside."""
    modules = sorted(PACKAGE.rglob('*.py'))
    assert len(modules) >= 11
    return [(str(path.relative_to(PACKAGE)), where.split(' ', 1)[1]) for path in modules
            for where in _names_a_patching_decorator(ast.parse(path.read_bytes()))]


# NEW-WP-16-1: a strict xfail until the contract fix R-01 (589c5949) took @deal.has() off price_from_snapshot.
def test_nothing_in_the_package_names_a_decorator_that_patches_the_process():
    assert _spelled_in_the_package() == []


def test_the_pinned_marker_is_the_only_one_the_package_names():
    """True with the defect and without it, so it was not part of the pin: while the one marker stood,
    a second - `deal.pure`, `deal.has` on another function or in another module - was refused here,
    where the strict xfail above would only have gone on failing. With the marker gone the test above
    refuses the first one too."""
    assert _spelled_in_the_package() in ([], [('sdk_gateway.py', 'deal.has')])


def test_the_one_spelling_the_allowlist_leaves_out_of_its_lists_is_the_one_pinned_here():
    """``tests/test_rebalance_allowlist.py`` lists what the package MAY spell, and `deal.has` is not
    allowed: its two closed lists leave exactly this spelling out of what they compare, so that they
    neither bless it nor go red for it - this file is where it is red when it is spelled (as strict
    xfails until R-01 took the decorator off, as plain tests since). Nothing else is left out."""
    import test_rebalance_allowlist as allowlist
    assert allowlist.SPELLED_AND_NOT_ALLOWED == {('sdk_gateway.py', 'deal', 'has')}
    assert allowlist.MODULE_MEMBERS['deal'] == {'ensure', 'pre', 'safe'}     # the project's rule: never has / pure
    assert not {'has', 'pure'} & allowlist.ATTRIBUTES['sdk_gateway.py']
    # ... and it is left out ONCE, where it was pinned: on the function this file's markers were about
    assert allowlist.PINNED_ON == {('sdk_gateway.py', 'deal', 'has'): price_from_snapshot.__name__}


# ---------------------------------------------------------------------------
# At most one marker, on one function (none, since R-01) - asked of the functions themselves, and of
# the process while they run
# ---------------------------------------------------------------------------
#
# The scans above read SPELLINGS, and a spelling can be missed: the verifier of the follow-up put a
# second marker on `sdk_gateway._num` through `import deal as _contracts`, which the scan (it looked
# for the name `deal`) and the allowlist (it drops the pinned word however often it occurs) both let
# through. The two tests below do not read the source. The first asks every function object of the
# package what contracts it carries; the second runs what the rebalancer does with the broker's
# evidence and its book and watches the process while it does.

def _functions_of_the_package() -> dict:
    """'module.Qualified.name' -> function, for every function the package's modules DEFINE: at the top
    level of a module and in its classes (methods, static and class methods, properties)."""
    import importlib
    import inspect
    found = {}
    for path in sorted(PACKAGE.rglob('*.py')):
        module = importlib.import_module(
            '.'.join(('trader', 'rebalance', *path.relative_to(PACKAGE).with_suffix('').parts)))
        for name, value in vars(module).items():
            if inspect.isfunction(value) and value.__module__ == module.__name__:
                found[f'{module.__name__}.{name}'] = value
            elif inspect.isclass(value) and value.__module__ == module.__name__:
                for member, held in vars(value).items():
                    for part in (getattr(held, '__func__', None), getattr(held, 'fget', None),
                                 getattr(held, 'fset', None), held):
                        if inspect.isfunction(part):
                            found[f'{module.__name__}.{value.__name__}.{member}'] = part
                            break
    return found


def test_the_census_reaches_the_functions_of_every_module_of_the_package():
    """The instrument, before what it is used for."""
    functions = _functions_of_the_package()
    for path in PACKAGE.glob('*.py'):
        if path.stem != '__init__':                          # the package's __init__ re-exports and defines nothing
            assert any(name.startswith(f'trader.rebalance.{path.stem}.') for name in functions), path.name
    for reached in ('trader.rebalance.sdk_gateway.price_from_snapshot', 'trader.rebalance.sdk_gateway._num',
                    'trader.rebalance.sdk_gateway._price', 'trader.rebalance.sdk_gateway.evidence_from_snapshot',
                    'trader.rebalance.sdk_gateway.SdkGateway.execution_evidence',
                    'trader.rebalance.sdk_gateway.SdkGateway.connect',                     # a classmethod
                    'trader.rebalance.fills.SleeveFillsStore._exists',                     # a staticmethod
                    'trader.rebalance.fills.ReconcileReport.matched_by_symbol',            # a property
                    'trader.rebalance.fills.check_journal_current', 'trader.rebalance.plan.reconcile_holdings',
                    'trader.rebalance.__main__.main', 'trader.rebalance.targets.load_targets'):
        assert reached in functions, reached
    assert len(functions) > 100


def test_no_function_of_the_package_carries_a_contract_that_patches_the_process_but_the_pinned_one():
    """Whatever name `deal` was imported under and however the decorator was spelled, a function that
    carries the marker says so when asked. True with the defect that was pinned and without it."""
    patching = sorted(name for name, function in _functions_of_the_package().items()
                      if any(isinstance(contract, introspection.Has)
                             for contract in introspection.get_contracts(function)))
    assert patching in ([], ['trader.rebalance.sdk_gateway.price_from_snapshot']), (
        f'functions of the package that swap the process\'s streams and socket class while they run: {patching}')


def test_the_census_sees_a_marker_under_every_spelling_and_none_where_there_is_none():
    """... on functions of this file's own: plainly, through another name for deal, by name, as
    `deal.pure`, and applied by hand - and not `ensure` / `safe` / `pre`, which patch nothing."""
    import deal as _contracts
    from deal import has as _free

    def patches(function) -> bool:
        return any(isinstance(contract, introspection.Has) for contract in introspection.get_contracts(function))

    assert patches(deal.has()(lambda x: x)) and patches(_contracts.has()(lambda x: x)) and patches(_free()(lambda x: x))
    assert patches(deal.pure(lambda x: x)) and patches(getattr(deal, 'h' + 'as')('io')(lambda x: x))
    assert not patches(deal.ensure(lambda _: True)(lambda x: x)) and not patches(deal.safe(lambda x: x))
    assert not patches(deal.pre(lambda x: True)(lambda x: x)) and not patches(lambda x: x)


def test_reading_the_brokers_evidence_the_book_and_the_journal_leaves_the_process_alone(tmp_duckdb_path):
    """Everything the adapter does EXCEPT pricing - where the pinned marker was - with the process watched
    throughout: mapping an execution snapshot (every number of every order row and receipt goes through
    `_num`, every receipt price through `_price`, every time through `_time`), the proposals, the book,
    NetLiquidation, the journal - and then the whole `reconcile` command, which reads all of it and
    prices nothing. A marker on any function these reach swaps the streams here."""
    import io

    from test_rebalance_gateway import order_row, receipt_row, snapshot_reply
    from test_rebalance_price_source import _sleeve
    from trader.rebalance import sdk_gateway
    from trader.rebalance.__main__ import main
    reply = snapshot_reply(
        orders=[order_row(901, 'AAPL', 'BUY', 'Filled', filled=25.0, avgFillPrice=200.2),
                order_row(905, 'MSFT', 'SELL', 'Submitted', filled=3.0, totalQuantity=7.0, remaining=4.0)],
        executions=[receipt_row('e1', 901, 10.0, 200.0), receipt_row('e2', 901, 15.0, 200.5, cum_qty=25.0),
                    receipt_row('e3', 905, 3.0, 400.0)])
    evidence = sdk_gateway.evidence_from_snapshot(reply, [901, 905])
    assert (len(evidence.orders), len(evidence.executions)) == (2, 3)          # it IS read: rows and receipts
    assert replaced_during(sdk_gateway.evidence_from_snapshot, (reply, [901, 905])) == []
    for helper, value in ((sdk_gateway._num, '25.0'), (sdk_gateway._num, NAN), (sdk_gateway._price, 200.5),
                          (sdk_gateway._price, UNSET), (sdk_gateway._time, '2026-09-29T14:31:05Z')):
        assert replaced_during(helper, (value,)) == [], helper.__name__
    gateway = _sleeve(tmp_duckdb_path, reply)              # one EXECUTED BUY 25 AAPL (order 901) in sleeve_s2p
    for read, arguments in ((gateway.execution_evidence, ([901],)), (gateway.proposals_in_group, ('sleeve_s2p',)),
                            (gateway.stock_positions, ()), (gateway.account_net_liquidation, ()),
                            (gateway.sleeve_holdings, ('s2p',))):
        assert replaced_during(read, arguments) == [], read.__name__
    out = io.StringIO()
    assert replaced_during(main, (['reconcile', '--sleeve', 's2p'],),
                           {'gateway_factory': lambda: gateway, 'out': out}) == []
    assert 'AAPL' in out.getvalue() and gateway.sleeve_holdings('s2p') == {'AAPL': 25.0}  # ... and it ran: journaled


class _Converts:
    """A snapshot field that is not a float: its conversion to one can write to standard output."""

    def __init__(self, noisily: bool):
        self.noisily = noisily

    def __float__(self) -> float:
        if self.noisily:
            print('converting')
        return 101.0


def test_a_field_that_converts_quietly_is_priced():
    assert price_from_snapshot({'last': _Converts(noisily=False), 'close': 90.0}) == 101.0


# NEW-WP-16-1: a strict xfail (raises=deal.SilentContractError) until the contract fix R-01 (589c5949).
def test_a_field_whose_conversion_writes_to_a_stream_is_priced_like_any_other(capsys):
    """The one input for which the marker changed the function's ANSWER: with standard output swapped
    for the duration of the call, the write raised ``deal.SilentContractError`` where the undecorated
    function prices the snapshot. ``MMR.snapshot`` and ``snapshots_by_symbol`` hand the adapter floats
    and None, so nothing the rebalancer receives is such a value - the answer was on record here as
    what the marker cost, not as what was wanted."""
    assert price_from_snapshot({'last': _Converts(noisily=True), 'close': 90.0}) == 101.0
    assert 'converting\n' in capsys.readouterr().out


@pytest.mark.parametrize('snapshot, wrong_answer, clause', [
    (ALL_THREE, 90.0, LAST_WINS),                                   # "previous close first"
    (ALL_THREE, 99.5, LAST_WINS),                                   # "midpoint before last"
    (ALL_THREE, None, LAST_WINS),
    ({'last': 7.0, 'close': 7.5}, 7.5, LAST_WINS),
    ({'last': 5.0}, -1.0, POSITIVE),
    ({'close': 5.0}, 0.0, POSITIVE),
    ({'close': 5.0}, NAN, POSITIVE),
    ({'close': 90.0}, None, NEVER_REFUSED),                         # "no close fallback"
    ({'bid': 99.0, 'ask': 100.0}, None, NEVER_REFUSED),
    ({'bid': 100.0, 'ask': 100.0}, None, NEVER_REFUSED),
    ({'last': 7.0}, None, NEVER_REFUSED),
    ({}, 5.0, NO_SNAPSHOT),
    (None, 5.0, NO_SNAPSHOT),
    # the unset sentinel, and what it turns into: what the function answered until decision 70 / BUG-159
    ({'last': UNSET}, UNSET, FINITE),
    ({'bid': UNSET, 'ask': UNSET}, float('inf'), FINITE),
])
def test_the_answer_a_wrong_implementation_would_give_is_refused_by_the_clause_that_names_it(
        snapshot, wrong_answer, clause):
    with pytest.raises(deal.PostContractError) as refused:
        _clauses()[clause].validate(snapshot, result=wrong_answer)
    assert refused.value.message == clause
    right_answer = price_from_snapshot(snapshot)
    for postcondition in _clauses().values():
        postcondition.validate(snapshot, result=right_answer)


@pytest.mark.parametrize('snapshot, answer', [
    ({'bid': 100.0, 'ask': 99.0}, None),                 # a crossed quote is not a price: refusing is right
    ({'bid': 99.0}, None),
    ({'last': -1.0, 'close': NAN}, None),
    ({'last': UNSET}, None),                             # the unset sentinel is no price: refusing is right
    ({'bid': UNSET, 'ask': UNSET}, None),
])
def test_the_contract_does_not_claim_more_than_is_true_today(snapshot, answer):
    for postcondition in _clauses().values():
        postcondition.validate(snapshot, result=answer)


_field = st.one_of(st.floats(allow_nan=True, allow_infinity=True), st.sampled_from([UNSET, -1.0, 0.0, None, 'n/a']),
                   st.floats(min_value=0.01, max_value=1e6), st.integers(-5, 5000))


@settings(max_examples=500, deadline=None)
@given(snapshot=st.dictionaries(st.sampled_from(['last', 'bid', 'ask', 'close', 'volume']), _field, max_size=5))
def test_the_contract_holds_at_run_time_for_every_snapshot_including_the_unset_sentinel(snapshot):
    """Called under contract: a postcondition that did not hold would raise here."""
    price = price_from_snapshot(snapshot)
    assert price is None or (isinstance(price, float) and price > 0 and not math.isnan(price))


# ---------------------------------------------------------------------------
# What bounded the harm of NEW-WP-16-1 and NEW-WP-16-2 while they stood: one Python thread
# ---------------------------------------------------------------------------

def test_the_process_the_rebalancer_runs_in_has_one_python_thread_the_production_sdk_client_included(
        tmp_path, monkeypatch):
    """The swap was process-wide, so what it could break was ANOTHER thread - and `python -m
    trader.rebalance` has none: the package starts no thread, and neither does the production gateway,
    built here exactly as the command line builds it (``SdkGateway.connect``: a real ``MMR`` and its
    real RPC client, which is synchronous). The client is pointed at a port of this machine that nothing
    listens on - ZeroMQ connects lazily, and nothing is sent. The day this fails, a marker of that kind
    put back would swap the streams under a thread that can be logging or opening a socket, and would no
    longer be a latent defect."""
    import trader
    from trader.rebalance.sdk_gateway import SdkGateway
    with socket.socket() as unused:
        unused.bind(('127.0.0.1', 0))
        port = unused.getsockname()[1]
    assert port not in (42001, 42002, 42003, 42005, 42006)
    template = (Path(trader.__file__).resolve().parents[1] / 'config_defaults' / 'trader.yaml').read_text()
    for live in ('42001', '42002', '42003', '42005', '42006'):
        assert f': {live}' in template
        template = template.replace(f': {live}', f': {port}')
    for operators in ('~/.local/share/mmr/data/', '~/.local/share/mmr/logs/'):
        assert operators in template
        template = template.replace(operators, f'{tmp_path}/')
    config = tmp_path / 'trader.yaml'
    config.write_text(template)
    for ambient in ('TRADER_CONFIG', 'TRADING_MODE', 'PAPER_TRADING', 'IB_ACCOUNT', 'IB_SERVER_PORT'):
        monkeypatch.delenv(ambient, raising=False)           # each would win over the file named here
    before = set(threading.enumerate())
    gateway = SdkGateway.connect(config_file=str(config), timeout=1)
    try:
        assert gateway._mmr._client.address == f'tcp://127.0.0.1:{port}' and gateway._mmr._client.is_setup
        assert price_from_snapshot(ALL_THREE) == 101.0
        started = set(threading.enumerate()) - before
        assert started == set(), f'the rebalancer\'s process now runs {sorted(thread.name for thread in started)}'
    finally:
        gateway.close()
    assert set(threading.enumerate()) - before == set()
