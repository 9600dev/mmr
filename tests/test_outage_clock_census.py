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
* a clock bound when its module was imported, in any way but the two the
  clocks do move (a name of the module's own: ``_now = dt.datetime.now`` at
  its top; a dataclass's default factory): a default argument, an attribute
  of a class - also wrapped, ``staticmethod(dt.datetime.now)`` - and the
  argument of a call made at import (``functools.partial(dt.datetime.now)``,
  an object that is built at import and handed the clock);
* a clock an object keeps from when it was built - ``self._clock = clock or
  time.monotonic`` in an ``__init__``, and any other place where a function
  hands a clock on as an object instead of reading it. The clocks move it for
  an object that is built while they are installed, which the Trader of every
  statement about time is; never for one that is built when its module is
  imported, and the source does not say which;
* a clock that is not Python's - ``pandas.Timestamp.now()``, and ``'now'`` /
  ``'today'`` handed to ``pandas`` as a string;
* a timer that waits in a thread or in a signal - ``threading.Timer``,
  ``signal.alarm`` / ``setitimer``, ``sched.scheduler``.

(The fourth review: the list said it held a clock "bound at import" and saw
two ways of binding one. The wall clock bound to a module-level name is now
MOVED - ``tests/test_order_lock_harness.py`` - and every other way a clock is
handed over as an object, at import or in a constructor, is seen here.)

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
KEPT_BY_AN_OBJECT = 'a clock an object keeps from when it was built'
NOT_PYTHONS = 'a clock that is not Python\'s'
A_TIMER = 'a timer that waits in a thread or in a signal'

#: (file, the function or class it is in, which way) -> what it is for. Only shrinks.
THE_LIST = {
    ('trader/listeners/ibreactive.py', 'IBAIORx.get_news_headlines', IMPORTED_WHERE_IT_IS_USED):
        'the week of headlines a news request asks IB for',
    ('trader/trading/portfolio_risk.py', 'PortfolioRiskAnalyzer._compute_correlations', IMPORTED_WHERE_IT_IS_USED):
        'the 90 days of daily bars the correlation of two holdings is computed over',
    ('trader/trading/portfolio_risk.py', 'CorrelationHistoryCache.__init__', KEPT_BY_AN_OBJECT):
        'how long the daily closes behind a correlation are kept before they are read again - a cache the '
        'portfolio-risk report may be handed; no order path builds one',
    ('trader/data/duckdb_store.py', 'DuckDBDataStore.quarantine', NOT_PYTHONS):
        'the quarantined_at column of a bar that was refused',
    ('trader/listeners/ib_history_worker.py', 'missing_session_days', NOT_PYTHONS):
        'the venue\'s current day, when the caller hands over no instant',
    # Unit C32 (BUG-271, the trader's half): TradeExecutioner._cancel_log_clock = staticmethod(time.monotonic).
    # Read by _say_cancel_not_made alone, which chooses between logging.error and logging.debug for a cancel
    # the trader has already decided not to make; no request is looked up, decided or answered by it.
    ('trader/trading/executioner.py', 'TradeExecutioner', BOUND_AT_IMPORT):
        'how often the ERROR line for one and the same cancel the trader does not make is said again (every '
        '300 s while it is asked) - it rations a log line; the cancel is decided and answered without it',
}

_WALL_CLOCK_READERS = {'now', 'utcnow', 'today'}
_CLOCKS_OF_TIME = {'monotonic', 'time', 'perf_counter', 'monotonic_ns', 'time_ns', 'perf_counter_ns',
                   'clock_gettime', 'clock_gettime_ns'}


class _Census(ast.NodeVisitor):
    """Every place in one file where a clock is reached in a way the list is about."""

    def __init__(self, file, tree):
        self.file = file
        self.found = set()
        self._inside = []                   # the classes and functions around the node, outermost first
        self._functions = 0                 # how many of them are functions
        #: the nodes that are a clock CALLED where it stands, and the ones handed over in a way the clocks move
        self._read_on_the_spot, self._moved = set(), set()
        #: what this file calls the ``time`` module, the two classes of ``datetime`` - and a clock of ``time``
        #: that it holds under a name of its own (``from time import monotonic``)
        self._time, self._wall_clocks, self._clocks_by_name = {'time', '_time'}, {'datetime', 'date'}, set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                self._time |= {alias.asname or alias.name for alias in node.names if alias.name == 'time'}
            elif isinstance(node, ast.ImportFrom) and node.module == 'datetime':
                self._wall_clocks |= {alias.asname or alias.name for alias in node.names
                                      if alias.name in ('datetime', 'date')}
            elif isinstance(node, ast.ImportFrom) and node.module == 'time':
                self._clocks_by_name |= {alias.asname or alias.name for alias in node.names
                                         if alias.name in _CLOCKS_OF_TIME}

    def _note(self, what):
        self.found.add((self.file, '.'.join(self._inside) or '(module)', what))

    # -- where we are
    def visit_ClassDef(self, node):
        self._inside.append(node.name)
        self.generic_visit(node)            # an attribute of the class is bound when the module is imported
        self._inside.pop()

    def _function(self, node):
        self._inside.append(node.name)
        # What is evaluated when the ``def`` runs - at import, for a function of a module or a method of a
        # class: its decorators and its defaults (``def lasted(now=dt.datetime.now)``).
        for at_definition in (list(node.decorator_list) + list(node.args.defaults)
                              + [default for default in node.args.kw_defaults if default is not None]):
            self.visit(at_definition)
        self._functions += 1
        for statement in node.body:
            self.visit(statement)
        self._functions -= 1
        self._inside.pop()

    visit_FunctionDef = visit_AsyncFunctionDef = _function

    def visit_Lambda(self, node):
        for at_definition in list(node.args.defaults) + [d for d in node.args.kw_defaults if d is not None]:
            self.visit(at_definition)
        self._functions += 1
        self.visit(node.body)
        self._functions -= 1

    # -- what is looked for
    def _is_a_clock(self, node):
        """``dt.datetime.now`` / ``datetime.now`` / ``date.today`` / ``time.monotonic`` as an OBJECT -
        spelled out, looked up by name (``getattr(time, 'monotonic')``) or held under a name of the
        file's own (``from time import monotonic``)."""
        if isinstance(node, ast.Name):
            return node.id in self._clocks_by_name and isinstance(node.ctx, ast.Load)
        if isinstance(node, ast.Attribute):
            owner, name = node.value, node.attr
        elif (isinstance(node, ast.Call) and ast.unparse(node.func) == 'getattr' and len(node.args) >= 2
              and isinstance(node.args[1], ast.Constant) and isinstance(node.args[1].value, str)):
            owner, name = node.args[0], node.args[1].value
        else:
            return False
        owner = ast.unparse(owner).split('.')[-1]
        if name in _WALL_CLOCK_READERS:
            return owner in self._wall_clocks
        return name in _CLOCKS_OF_TIME and owner in self._time

    def _a_clock_handed_over(self, node):
        """A clock that is not called where it stands and not handed over in one of the two ways
        the clocks move: inside a function it is kept by whatever the function builds or returns;
        anywhere else it was bound when the module was imported."""
        if self._is_a_clock(node) and id(node) not in self._read_on_the_spot and id(node) not in self._moved:
            self._note(KEPT_BY_AN_OBJECT if self._functions else BOUND_AT_IMPORT)

    def _a_name_of_the_modules_own(self, targets, value):
        """``_now = dt.datetime.now`` at the top of a module: a global, and the clocks move it."""
        if not self._inside and value is not None and all(isinstance(target, ast.Name) for target in targets):
            self._moved.add(id(value))

    def visit_Assign(self, node):
        self._a_name_of_the_modules_own(node.targets, node.value)
        self.generic_visit(node)

    def visit_AnnAssign(self, node):
        self._a_name_of_the_modules_own([node.target], node.value)
        self.generic_visit(node)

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

    def visit_Name(self, node):
        self._a_clock_handed_over(node)

    def visit_Attribute(self, node):
        if node.attr == 'Timer' or (node.attr in ('alarm', 'setitimer')
                                    and ast.unparse(node.value).split('.')[-1] == 'signal'):
            self._note(A_TIMER)
        self._a_clock_handed_over(node)
        self.generic_visit(node)

    def visit_Call(self, node):
        function = node.func
        self._read_on_the_spot.add(id(function))
        if self._inside and not self._functions and ast.unparse(function).split('.')[-1] == 'field':
            # the default factory of a dataclass's field: the clocks move the cell it is kept in
            self._moved |= {id(keyword.value) for keyword in node.keywords if keyword.arg == 'default_factory'}
        self._a_clock_handed_over(node)             # ``getattr(time, 'monotonic')``, not called on the spot
        if isinstance(function, ast.Attribute) and function.attr in _WALL_CLOCK_READERS:
            owner = function.value
            if (isinstance(owner, ast.Call) and ast.unparse(owner.func) == 'type') or (
                    isinstance(owner, ast.Attribute) and owner.attr == '__class__'):
                self._note(THROUGH_AN_OBJECT)
            elif ast.unparse(owner).split('.')[-1] == 'Timestamp':
                self._note(NOT_PYTHONS)
        if ast.unparse(function).split('.')[-1] in ('Timestamp', 'to_datetime') and node.args and (
                isinstance(node.args[0], ast.Constant) and node.args[0].value in ('now', 'today')):
            self._note(NOT_PYTHONS)                 # ``pd.Timestamp('now')``: the clock of pandas, by name
        if ast.unparse(function).split('.')[-1] in ('__import__', 'import_module') and node.args and (
                isinstance(node.args[0], ast.Constant) and str(node.args[0].value).split('.')[0] == 'datetime'):
            self._note(IMPORTED_WHERE_IT_IS_USED)
        self.generic_visit(node)


def census_of(source, file='a_file.py'):
    tree = ast.parse(source)
    census = _Census(file, tree)
    census.visit(tree)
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
    # ---- the fourth review: a clock handed over as an object, wherever that is done
    'a clock an object keeps from its constructor on': ('''
import time


class Executioner:
    def __init__(self, clock=None):
        self._seed_clock = time.monotonic
        self._failing_since = None
''', {('Executioner.__init__', KEPT_BY_AN_OBJECT)}),
    'the wall clock an object keeps, or the one it is handed': ('''
import datetime as dt
import time as time_


class Outage:
    def __init__(self, clock=None, now=None):
        self._clock = clock or time_.perf_counter
        self._now = now or dt.datetime.now
''', {('Outage.__init__', KEPT_BY_AN_OBJECT)}),
    'a clock that a function hands on': ('''
import functools
import time
from datetime import datetime as wall_clock


def how_long():
    began = time.monotonic()
    return lambda clock=time.monotonic: clock() - began


def since_when():
    return functools.partial(wall_clock.utcnow)
''', {('how_long', KEPT_BY_AN_OBJECT), ('since_when', KEPT_BY_AN_OBJECT)}),
    'a clock of time that the file holds under a name of its own, kept by an object': ('''
from time import monotonic as ticks


class Outage:
    clock = ticks

    def __init__(self):
        self._clock = ticks
        self.began = ticks()
''', {('Outage', BOUND_AT_IMPORT), ('Outage.__init__', KEPT_BY_AN_OBJECT)}),
    'a clock that is wrapped before it is bound at import': ('''
import datetime as dt
import functools

_now = functools.partial(dt.datetime.now)


class Outage:
    now = staticmethod(dt.datetime.now)
''', {('(module)', BOUND_AT_IMPORT), ('Outage', BOUND_AT_IMPORT)}),
    'an object that is built at import and handed the clock': ('''
import datetime as dt
import time


class Outage:
    def __init__(self, now, ticks):
        self._now, self._ticks = now, ticks


OUTAGE = Outage(dt.datetime.now, ticks=time.monotonic)
CLOCKS = {'wall': dt.date.today}
''', {('(module)', BOUND_AT_IMPORT)}),
    'a clock that is looked up by its name': ('''
import datetime as dt
import time


class Outage:
    clock = getattr(time, 'monotonic')

    def lasted(self, now=getattr(dt.datetime, 'now')):
        return getattr(time, 'time')() - getattr(self, 'began')
''', {('Outage', BOUND_AT_IMPORT), ('Outage.lasted', BOUND_AT_IMPORT)}),
    'the clock of pandas, asked for by name': ('''
import pandas as pd


def lasted(since):
    return pd.Timestamp('now') - since, pd.to_datetime('today')
''', {('lasted', NOT_PYTHONS)}),
}

#: ... and what it must NOT take for one: the ways the clocks do move.
_THE_CLOCKS_MOVE_THESE = '''
import datetime as dt
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from time import monotonic

# a clock bound to a name of the module's own when it is imported: a global, moved like any other
_now = dt.datetime.now
_utcnow: object = datetime.utcnow
_today = date.today
_ticks = _clock = time.monotonic
_by_name = monotonic


@dataclass
class Signal:
    source_name: str
    date_time: dt.datetime = field(default_factory=dt.datetime.now)
    ticks: float = field(default_factory=time.monotonic)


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
