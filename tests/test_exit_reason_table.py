"""Which rule each mint site claims, and who reads what the chokepoint cancelled.

Two tables read off the source (AST, not grep), so that a change to either is
a visible edit of this file and not a line in a larger diff.

1. EXIT REASONS. ``tests/test_exit_reason_wiring.py`` checks that every mint
   site STATES an ``ExitReason``. It does not check which one, and the value
   is what decides whether reduction coordination runs: the chokepoint skips
   it for ``PROTECTIVE_CHILD`` (a bracket leg has no position to coordinate
   against yet). The resize trim and the restore of a displaced stop minted as
   ``PROTECTIVE_CHILD`` passed the whole suite (register gap G08, S01 mutants
   M19 / M20): a trim would go out beside an unconfirmed close, a restored
   stop beside another owner's stop. The behaviour is pinned in
   ``test_displaced_record_lifetime.py``; this is the table.

2. THE DISPLACED RECORD. Reduction coordination cancels the caller's own
   working exits and leaves a record on the executioner. Only a caller that
   reads it can report or restore what was cancelled. The table lists every
   function that hands the chokepoint an order and says whether that path
   reads the record. Until BUG-05 was repaired the expressive path (approve,
   the executor, the emergency close) and the restore itself did not; they
   do now. The last path that did not was the resize trim, listed here as
   one that "cannot displace: it defers, with nothing changed, when any
   working exit exists". That was not true (BUG-276): it defers on what
   IB's answer to this client's open-orders request shows, and reduction
   coordination reads every working order the service knows of - an exit
   the first read missed was cancelled by the trim and nobody was told. It
   reads the record now, so every path does; a record that any path leaves
   unread is thrown away - logged, never applied - when the next request
   takes the order lock (``Trader._discard_unread_displaced``, the reader
   that is nobody's).
"""
from __future__ import annotations

import ast
import pathlib

from trader.trading.approved_order import ExitReason

REPO = pathlib.Path(__file__).resolve().parent.parent


def _calls(name: str):
    """(relative path, enclosing function path, call node) for every call of ``name`` in trader/."""
    found = []
    for path in sorted((REPO / 'trader').rglob('*.py')):
        tree = ast.parse(path.read_text())
        rel = str(path.relative_to(REPO))

        def walk(node, scope):
            for child in ast.iter_child_nodes(node):
                inner = scope
                if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                    inner = scope + (child.name,)
                if isinstance(child, ast.Call):
                    function = child.func
                    called = function.attr if isinstance(function, ast.Attribute) else getattr(function, 'id', None)
                    if called == name:
                        found.append((rel, '.'.join(scope), child))
                walk(child, inner)

        walk(tree, ())
    return found


def _keyword(call: ast.Call, name: str) -> str | None:
    for keyword in call.keywords:
        if keyword.arg == name:
            return ast.unparse(keyword.value)
    return None


# ---------------------------------------------------------------------------
# 1. Exit reasons
# ---------------------------------------------------------------------------

# mint site -> (is_exit, exit_reason), as written in the source
MINT_SITES = {
    # The direct path (`mmr buy` / `sell` / `close`): the classifier's verdict against the live position.
    ('trader/trading/executioner.py', 'TradeExecutioner.place_order'):
        ('is_exit', 'ExitReason.POSITION_CLASSIFIED'),
    # Every leg of an expressive order goes through one helper; its callers say which leg (below).
    ('trader/trading/trading_runtime.py', 'Trader._place_expressive_order._place_and_wait'):
        ('leg_is_exit', 'leg_reason'),
    # The resize trim reduces a position it has just read.
    ('trader/trading/trading_runtime.py', 'Trader._resize_position'):
        ('True', 'ExitReason.POSITION_CLASSIFIED'),
    # A standalone protective order, validated exit-class and no larger than the position just above.
    ('trader/trading/trading_runtime.py', 'Trader._place_standalone_order'):
        ('True', 'ExitReason.VALIDATED_STANDALONE'),
    # Putting back a displaced protective order.
    ('trader/trading/trading_runtime.py', 'Trader._restore_displaced'):
        ('True', 'ExitReason.VALIDATED_STANDALONE'),
}

# How the expressive path calls its helper: (is the leg an exit?, gate record, reason), per kind of leg.
ENTRY_LEG = ('is_exit', 'entry_checks', 'ExitReason.POSITION_CLASSIFIED')
PROTECTIVE_LEG = ('True', None, None)        # no gate record; the helper's default reason applies
# entries: bracket, trailing, stop-loss, plain | protective legs: take-profit, bracket stop, trail, stop
EXPRESSIVE_LEGS = {'entry': 4, 'protective': 4}


def test_the_reasons_are_these_three():
    assert {reason.name for reason in ExitReason} == {
        'POSITION_CLASSIFIED', 'PROTECTIVE_CHILD', 'VALIDATED_STANDALONE'}


def test_every_mint_site_claims_the_reason_in_the_table():
    sites = {(rel, scope): (_keyword(call, 'is_exit'), _keyword(call, 'exit_reason'))
             for rel, scope, call in _calls('mint_approved_order')}
    assert len(sites) == len(_calls('mint_approved_order')), 'two mint sites in one function: tell them apart here'
    assert sites == MINT_SITES, (
        'a mint site was added, removed, or claims another rule. PROTECTIVE_CHILD skips reduction '
        'coordination at the chokepoint; any other change decides which orders are gated. '
        f'New or changed: { {k: v for k, v in sites.items() if MINT_SITES.get(k) != v} }; '
        f'gone: {sorted(set(MINT_SITES) - set(sites))}')


def test_the_expressive_helper_defaults_to_protective_child_and_no_other_default():
    (helper,) = [node for node in ast.walk(ast.parse((REPO / 'trader/trading/trading_runtime.py').read_text()))
                 if isinstance(node, ast.AsyncFunctionDef) and node.name == '_place_and_wait']
    names = [argument.arg for argument in helper.args.args]
    defaults = dict(zip(names[len(names) - len(helper.args.defaults):],
                        (ast.unparse(default) for default in helper.args.defaults)))
    assert defaults == {'leg_is_exit': 'False', 'leg_checks': 'None',
                        'leg_reason': 'ExitReason.PROTECTIVE_CHILD'}


def test_only_entries_are_position_classified_and_only_legs_are_protective_children():
    legs = [(_keyword(call, 'leg_is_exit'), _keyword(call, 'leg_checks'), _keyword(call, 'leg_reason'))
            for rel, scope, call in _calls('_place_and_wait')
            if (rel, scope) == ('trader/trading/trading_runtime.py', 'Trader._place_expressive_order')]
    assert legs.count(ENTRY_LEG) == EXPRESSIVE_LEGS['entry']
    assert legs.count(PROTECTIVE_LEG) == EXPRESSIVE_LEGS['protective']
    assert len(legs) == sum(EXPRESSIVE_LEGS.values()), (
        f'a leg of the expressive path is minted some other way: '
        f'{[leg for leg in legs if leg not in (ENTRY_LEG, PROTECTIVE_LEG)]}')


# ---------------------------------------------------------------------------
# 2. Who reads the record of what coordination cancelled
# ---------------------------------------------------------------------------

READS = 'reads the record'
# function that hands the chokepoint an order -> does this path read the displaced record, and where / why not
CHOKEPOINT_CALLERS = {
    ('trader/trading/executioner.py', 'TradeExecutioner.place_order'):
        (READS, 'in Trader.place_order_simple, after the placement returns and before the order lock is '
                'released; TraderServiceApi.place_order_simple reads it only for a trader that handed '
                'nothing over (one without a durable journal), and then only reports. One case reads it '
                'earlier, in Trader._rejected_after_displacing, inside the intent: a direct order that '
                'cancelled one of the caller\'s exits waits for the broker\'s verdict, and one the broker '
                'REJECTED puts those exits back there, no larger than the position (owner decision 4, '
                'and the answer of 2026-12-15 about `mmr close` / `mmr sell`; fix unit D57)'),
    ('trader/trading/trading_runtime.py', 'Trader._place_standalone_order'):
        (READS, 'in the same function, on every outcome'),
    ('trader/trading/trading_runtime.py', 'Trader._place_expressive_order._place_and_wait'):
        (READS, 'in Trader._report_displaced, which the outermost Trader.place_expressive_order calls before '
                'it releases the order lock (the halves of a flip leave the record to that call): approve, '
                'the executor and the emergency close name what they cancelled. One case reads it earlier, '
                'in Trader._place_expressive_order itself: the closing entry of an OPERATOR command that the '
                'broker rejected puts its exits back there, no larger than the position (owner decision 4 '
                'of 2026-12-13, the former N1); the executor and the emergency close put nothing back'),
    ('trader/trading/trading_runtime.py', 'Trader._resize_position'):
        (READS, 'in the same function, after the placement returns and on either outcome, under the hold of '
                'the order lock that produced the record: a trim that went out names what it cancelled in '
                'warnings and in its protection field, a trim that failed in one sentence; it puts nothing '
                "back. It defers when IB's open-orders answer shows a working exit - but coordination reads "
                "the session's own list, which can hold one that answer did not (BUG-276)"),
    ('trader/trading/trading_runtime.py', 'Trader._restore_displaced'):
        (READS, 'in the same function, after its loop: an exit it put back and a later re-placement '
                'cancelled again is reported as not restored'),
}
RECORD_READERS = {
    ('trader/trading/trading_runtime.py', 'Trader._place_standalone_order'): 2,     # normal path and except branch
    ('trader/trading/trading_runtime.py', 'Trader.place_order_simple'): 1,          # the direct path, under its lock
    # ... and where the broker's rejection of a direct order that cancelled the caller's exits is
    # seen: they are put back there, inside its intent (fix unit D57, owner decision 4)
    ('trader/trading/trading_runtime.py', 'Trader._rejected_after_displacing'): 1,
    # its fallback (above): in the placement the handler runs as a task and answers for at its deadline (D42)
    ('trader/messaging/trader_service_api.py', 'TraderServiceApi.place_order_simple.placed'): 1,
    ('trader/trading/trading_runtime.py', 'Trader._report_displaced'): 1,           # the expressive path
    # ... and where the broker's rejection of an operator's closing entry is seen: the exits it
    # cancelled are put back there, inside its intent (fix unit D36, owner decision 4)
    ('trader/trading/trading_runtime.py', 'Trader._place_expressive_order'): 1,
    ('trader/trading/trading_runtime.py', 'Trader._resize_position'): 1,            # the trim, on either outcome
    ('trader/trading/trading_runtime.py', 'Trader._restore_displaced'): 1,          # what the restore itself cancelled
    # Nobody's reader: at the start of every outermost hold of the order lock, a record the
    # previous workflow left unread is logged and dropped. It reports to no request and
    # re-places nothing.
    ('trader/trading/trading_runtime.py', 'Trader._discard_unread_displaced'): 1,
}


def test_every_path_to_the_chokepoint_is_in_the_table():
    callers = {(rel, scope) for rel, scope, _call in _calls('subscribe_place_order_direct')}
    assert callers == set(CHOKEPOINT_CALLERS), (
        'a function started (or stopped) handing orders to the placement chokepoint. If it can '
        'send a reduction that is not a bracket leg, coordination can cancel working exits for '
        'it: say here whether it reads the record. '
        f'New: {sorted(callers - set(CHOKEPOINT_CALLERS))}; gone: {sorted(set(CHOKEPOINT_CALLERS) - callers)}')


def test_the_record_is_read_exactly_where_the_table_says():
    readers: dict = {}
    for rel, scope, _call in _calls('pop_displaced'):
        readers[(rel, scope)] = readers.get((rel, scope), 0) + 1
    assert readers == RECORD_READERS, (
        'the set of places that read what reduction coordination cancelled has changed; update '
        f'CHOKEPOINT_CALLERS with it. Found {readers}')


def test_no_path_to_the_chokepoint_leaves_the_record_unread():
    """Every function that hands the chokepoint a non-child exit reads the record. The resize
    trim was the exception, on the claim that it "cannot displace" because it defers when any
    working exit exists; it could (BUG-276: its deferral and the coordination read two
    different lists), and it reads the record now. A new path that forgets would have to be
    written into the table as 'never' - and then explain itself here."""
    unread = {caller for caller, (reads, _why) in CHOKEPOINT_CALLERS.items() if reads != READS}
    assert unread == set()


def test_the_report_and_the_discard_are_each_called_from_one_place():
    """The expressive report belongs to the public entry of that path, once per placement;
    the discard to the outermost hold of the order lock. Called from anywhere else, the
    record would be read in the middle of the placement that is still producing it - or
    thrown away there."""
    callers = {name: sorted((rel, scope) for rel, scope, _call in _calls(name))
               for name in ('_report_displaced', '_discard_unread_displaced')}
    assert callers == {
        '_report_displaced': [('trader/trading/trading_runtime.py', 'Trader.place_expressive_order')],
        '_discard_unread_displaced': [('trader/trading/trading_runtime.py', 'Trader.serialized_orders')],
    }


def test_the_record_is_cleared_only_by_the_function_that_reads_it():
    """Coordination appends to the record; ``pop_displaced`` hands it over and clears it;
    nothing else assigns it. The chokepoint used to reset it on every pass, so the second
    pass of one placement - the opening half of a position-crossing order - erased what the
    first had cancelled before anyone had read it (BUG-55)."""
    tree = ast.parse((REPO / 'trader/trading/executioner.py').read_text())
    assigned_in = []

    def names_the_record(target):
        # self._displaced, or the same slot spelled self.__dict__['_displaced']
        return any((isinstance(part, ast.Attribute) and part.attr == '_displaced')
                   or (isinstance(part, ast.Constant) and part.value == '_displaced')
                   for part in ast.walk(target))

    def walk(node, scope):
        for child in ast.iter_child_nodes(node):
            inner = scope + (child.name,) if isinstance(
                child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) else scope
            targets = (child.targets if isinstance(child, (ast.Assign, ast.Delete))
                       else [child.target] if isinstance(child, (ast.AugAssign, ast.AnnAssign)) else [])
            assigned_in.extend('.'.join(scope) for target in targets if names_the_record(target))
            walk(child, inner)

    walk(tree, ())
    assert assigned_in == ['TradeExecutioner.pop_displaced']


def test_the_record_itself_is_touched_only_in_the_executioner():
    """Coordination appends, ``pop_displaced`` reads and clears - all in one file. Another
    module reaching for the attribute would give the record a second lifetime nobody has
    reasoned about."""
    touching = set()
    for path in sorted((REPO / 'trader').rglob('*.py')):
        text = path.read_text()
        if '_displaced' not in text:
            continue
        for node in ast.walk(ast.parse(text)):
            if ((isinstance(node, ast.Attribute) and node.attr == '_displaced')
                    or (isinstance(node, ast.Constant) and node.value == '_displaced')):
                touching.add(str(path.relative_to(REPO)))
    assert touching == {'trader/trading/executioner.py'}, touching
