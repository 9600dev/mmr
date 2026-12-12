"""The clocks no statement about a long outage can move, where the order path lives: a list.

The statements about an outage that LASTS - statement 6 of
``tests/invariants/test_unreadable_order_history.py``, its companion
``..._at_the_broker.py`` and the last part of
``tests/test_no_storage_on_event_loop.py`` - send orders into an outage a
minute, an hour, a day and a week after it began. They can only do that by
moving time (``LaterClocks``, ``tests/order_lock_harness.py``): ``time.*`` for
every module, the wall clock wherever a module of the package reads it through
a global of its own, and a dataclass field that defaults to ``now``.

Some ways of learning how long something has lasted are out of their reach,
and a cure for a store that cannot be read which refuses for half a minute by
one of them and then carries on without the order history passes every one of
those statements. Two were shown to do so, with one real wait of 31 seconds:
``from datetime import datetime`` inside the function that asks, and a
``threading.Timer``.

This file states nothing about an outage. It keeps a LIST: every place, in the
directories trader_service's order path lives in, where a clock is reached in
one of the ways below. There are a handful, none of them near the gate, and
each says what it is for. A new one fails here - so that it is looked at by
somebody who has been told that the time statements cannot see it - and so
does an entry that is no longer true.

What is listed:

* the wall clock imported where it is used - ``import datetime`` or
  ``from datetime import ...`` inside a function, ``__import__('datetime')``,
  ``importlib.import_module('datetime')``;
* the wall clock reached through an object - ``type(since).now()``,
  ``since.__class__.now()``;
* a clock bound when its module was imported, other than as a dataclass's
  default factory (which the clocks do move): a default argument, an
  attribute of a class;
* a clock that is not Python's - ``pandas.Timestamp.now()``;
* a timer that waits in a thread or in a signal - ``threading.Timer``,
  ``signal.alarm`` / ``setitimer``, ``sched.scheduler``.

What is NOT listed, and so still neither moved nor seen: a wait made in a
thread in any other way (``time.sleep``, an event's or a lock's timeout, a
queue's - the retry loops of the stores are full of them), a clock read in C
or by the database (``now()`` in SQL, a file's modification time), and
anything outside the directories below - the CLI, the SDK and the strategy
service are other processes and hold no gate.
"""
import ast
import pathlib

import pytest

REPO = pathlib.Path(__file__).resolve().parent.parent

#: Where trader_service's order path lives: the gate and the two order paths, the stores and the
#: journals, the RPC layer, the broker adapter, and what they share.
WHERE_THE_ORDER_PATH_LIVES = ('trader/trading', 'trader/data', 'trader/messaging', 'trader/listeners',
                              'trader/common')

IMPORTED_WHERE_IT_IS_USED = 'the wall clock imported where it is used'
THROUGH_AN_OBJECT = 'the wall clock reached through an object'
BOUND_AT_IMPORT = 'a clock bound when its module was imported'
NOT_PYTHONS = 'a clock that is not Python\'s'
A_TIMER = 'a timer that waits in a thread or in a signal'

#: (file, the function or class it is in, which way) -> what it is for. Only shrinks.
THE_LIST = {
    ('trader/listeners/ibreactive.py', 'IBAIORx.get_news_headlines', IMPORTED_WHERE_IT_IS_USED):
        'the week of headlines a news request asks IB for',
    ('trader/trading/portfolio_risk.py', 'PortfolioRiskAnalyzer._compute_correlations', IMPORTED_WHERE_IT_IS_USED):
        'the 90 days of daily bars the correlation of two holdings is computed over',
    ('trader/data/duckdb_store.py', 'DuckDBDataStore.quarantine', NOT_PYTHONS):
        'the quarantined_at column of a bar that was refused',
    ('trader/listeners/ib_history_worker.py', 'missing_session_days', NOT_PYTHONS):
        'the venue\'s current day, when the caller hands over no instant',
}

_WALL_CLOCK_READERS = {'now', 'utcnow', 'today'}
_CLOCKS_OF_TIME = {'monotonic', 'time', 'perf_counter', 'monotonic_ns', 'time_ns', 'perf_counter_ns'}


class _Census(ast.NodeVisitor):
    """Every place in one file where a clock is reached in a way the list is about."""

    def __init__(self, file):
        self.file = file
        self.found = set()
        self._inside = []                   # the classes and functions around the node, outermost first
        self._functions = 0                 # how many of them are functions

    def _note(self, what):
        self.found.add((self.file, '.'.join(self._inside) or '(module)', what))

    # -- where we are
    def visit_ClassDef(self, node):
        self._inside.append(node.name)
        for statement in node.body:
            # a clock kept as an attribute of the class: ``clock = time.monotonic``
            if isinstance(statement, (ast.Assign, ast.AnnAssign)) and statement.value is not None and (
                    self._is_a_clock_handed_over(statement.value)):
                self._note(BOUND_AT_IMPORT)
        self.generic_visit(node)
        self._inside.pop()

    def _function(self, node):
        self._inside.append(node.name)
        # a clock as a default: ``def lasted(now=dt.datetime.now)``
        for default in list(node.args.defaults) + [d for d in node.args.kw_defaults if d is not None]:
            if self._is_a_clock_handed_over(default):
                self._note(BOUND_AT_IMPORT)
        self._functions += 1
        self.generic_visit(node)
        self._functions -= 1
        self._inside.pop()

    visit_FunctionDef = visit_AsyncFunctionDef = _function

    # -- what is looked for
    @staticmethod
    def _is_a_clock_handed_over(node):
        """``dt.datetime.now`` / ``datetime.now`` / ``date.today`` / ``time.monotonic`` as an
        OBJECT - not a call of it, which reads the clock when the line runs."""
        if not isinstance(node, ast.Attribute):
            return False
        owner = ast.unparse(node.value)
        if node.attr in _WALL_CLOCK_READERS:
            return owner.split('.')[-1] in ('datetime', 'date')
        return node.attr in _CLOCKS_OF_TIME and owner.split('.')[-1] in ('time', '_time')

    def visit_Import(self, node):
        if self._functions and any(alias.name.split('.')[0] == 'datetime' for alias in node.names):
            self._note(IMPORTED_WHERE_IT_IS_USED)
        if any(alias.name.split('.')[0] == 'sched' for alias in node.names):
            self._note(A_TIMER)

    def visit_ImportFrom(self, node):
        module = (node.module or '').split('.')[0]
        if self._functions and module == 'datetime':
            self._note(IMPORTED_WHERE_IT_IS_USED)
        if module == 'sched' or (module == 'threading' and any(alias.name == 'Timer' for alias in node.names)) or (
                module == 'signal' and any(alias.name in ('alarm', 'setitimer') for alias in node.names)):
            self._note(A_TIMER)

    def visit_Attribute(self, node):
        if node.attr == 'Timer' or (node.attr in ('alarm', 'setitimer')
                                    and ast.unparse(node.value).split('.')[-1] == 'signal'):
            self._note(A_TIMER)
        self.generic_visit(node)

    def visit_Call(self, node):
        function = node.func
        if isinstance(function, ast.Attribute) and function.attr in _WALL_CLOCK_READERS:
            owner = function.value
            if (isinstance(owner, ast.Call) and ast.unparse(owner.func) == 'type') or (
                    isinstance(owner, ast.Attribute) and owner.attr == '__class__'):
                self._note(THROUGH_AN_OBJECT)
            elif ast.unparse(owner).split('.')[-1] == 'Timestamp':
                self._note(NOT_PYTHONS)
        if ast.unparse(function).split('.')[-1] in ('__import__', 'import_module') and node.args and (
                isinstance(node.args[0], ast.Constant) and str(node.args[0].value).split('.')[0] == 'datetime'):
            self._note(IMPORTED_WHERE_IT_IS_USED)
        self.generic_visit(node)


def census_of(source, file='a_file.py'):
    census = _Census(file)
    census.visit(ast.parse(source))
    return census.found


def _the_files():
    return sorted(str(path.relative_to(REPO)) for directory in WHERE_THE_ORDER_PATH_LIVES
                  for path in (REPO / directory).rglob('*.py'))


def _what_is_there():
    found = set()
    for file in _the_files():
        found |= census_of((REPO / file).read_text(), file)
    return found


def test_no_clock_the_time_statements_cannot_move_is_reached_where_the_order_path_lives_that_is_not_on_the_list():
    files = _the_files()
    assert len(files) > 60 and 'trader/trading/risk_gate.py' in files and 'trader/data/event_store.py' in files, (
        'the census is not looking where the order path lives')
    new = _what_is_there() - set(THE_LIST)
    assert not new, (
        'a clock is now reached, where the order path lives, in a way no statement about a long outage can '
        f'move: {sorted(new)}. Those statements (tests/invariants/test_unreadable_order_history.py, statement 6) '
        'move time.* for every module and the wall clock where a module reads it through a global of its own; '
        'code that learned from THIS clock how long a store had been unreadable, and carried on without the '
        'order history after a while, would pass every one of them. If it has nothing to do with how long '
        'something has lasted, read the clock through the module\'s own `dt` / `time` (and it is moved), or '
        'add it to THE_LIST with what it is for')


def test_the_list_lists_nothing_that_is_no_longer_there():
    gone = set(THE_LIST) - _what_is_there()
    assert not gone, f'no longer there - remove from THE_LIST (it only shrinks): {sorted(gone)}'
    assert all(what_for.strip() for what_for in THE_LIST.values()), 'every entry says what the clock is for'


#: source -> the ways the census has to see in it.
_THE_CENSUS_SEES = {
    'a wall clock imported inside the function that asks': ('''
class Gate:
    def history(self, since):
        from datetime import datetime as clock
        return clock.now()
''', {('Gate.history', IMPORTED_WHERE_IT_IS_USED)}),
    'the datetime module imported inside a nested function': ('''
def outer():
    def inner():
        import datetime as _dt
        return _dt.datetime.now()
    return inner
''', {('outer.inner', IMPORTED_WHERE_IT_IS_USED)}),
    'the datetime module imported by name': ('''
import importlib

def lasted():
    return importlib.import_module('datetime').datetime.now(), __import__('datetime').date.today()
''', {('lasted', IMPORTED_WHERE_IT_IS_USED)}),
    'the class of a datetime that was handed over': ('''
def lasted(since):
    return (type(since).now() - since).total_seconds(), since.__class__.utcnow()
''', {('lasted', THROUGH_AN_OBJECT)}),
    'a timer thread': ('''
import threading as _threading

class Gate:
    def history(self):
        self._timer = _threading.Timer(30.0, self._give_up)
        self._timer.start()
''', {('Gate.history', A_TIMER)}),
    'a timer imported by name, an alarm, a scheduler': ('''
import sched
import signal
from threading import Timer

def arm():
    signal.alarm(30)
''', {('(module)', A_TIMER), ('arm', A_TIMER)}),
    'a clock as a default argument and as an attribute of a class': ('''
import datetime as dt
import time

class Outage:
    clock = time.monotonic

    def lasted(self, now=dt.datetime.now, *, today=dt.date.today):
        return now()
''', {('Outage', BOUND_AT_IMPORT), ('Outage.lasted', BOUND_AT_IMPORT)}),
    'the clock of pandas': ('''
import pandas as pd

def lasted(since):
    return pd.Timestamp.now(tz='UTC') - since
''', {('lasted', NOT_PYTHONS)}),
}

#: ... and what it must NOT take for one: the ways the clocks do move.
_THE_CLOCKS_MOVE_THESE = '''
import datetime as dt
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from time import monotonic


@dataclass
class Signal:
    source_name: str
    date_time: dt.datetime = field(default_factory=dt.datetime.now)


class Gate:
    started = dt.datetime(2026, 12, 8, 14, 5)

    def history(self, since, deadline=30.0):
        import time as _time
        from trader.data.event_store import EventType
        one_hour_ago = dt.datetime.now() - dt.timedelta(hours=1)
        return (one_hour_ago, datetime.now(), date.today(), time.monotonic(), _time.time(), monotonic(),
                dt.datetime.fromtimestamp(time.time()), EventType, self.timer_of_a_strategy.Timeout)
'''


@pytest.mark.parametrize('case', list(_THE_CENSUS_SEES))
def test_the_census_sees(case):
    source, expected = _THE_CENSUS_SEES[case]
    assert {(where, what) for _file, where, what in census_of(source)} == expected


def test_the_census_does_not_list_a_clock_that_the_time_statements_do_move():
    assert census_of(_THE_CLOCKS_MOVE_THESE) == set()
