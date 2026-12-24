"""The same history, read as it comes and read after an outage: a trigger fires at the same moments.

Rows of the logs are read late after a restart, and the moments of a clock come all at once. What was
decided must not depend on that (trader/triggers/book.py). Prices are not here: what they do while
nobody listens is lost, and said (`not_known`).
"""

import json
import tempfile
from pathlib import Path

from hypothesis import assume, given, settings, strategies as st

from trader.triggers.book import TriggerBook
from trader.triggers.conditions import leaves, parse

T0, LASTS = 1_000_000.0, 260
A, B = {'signal': 'a'}, {'signal': 'b'}
FILLED, CANCELLED, MINUTE = {'order': 'filled'}, {'order': 'cancelled'}, {'time': 'every 1m'}

_EVENT = st.sampled_from([A, B, FILLED, {'any': [A, FILLED]}, {'order': 'filled', 'order_id': 1}])
_WITHIN, _SAME = st.integers(3, 70), st.booleans()
_NO = st.builds(lambda what, long: {'no': what, 'for': long}, _EVENT, _WITHIN)
_AFTER = st.builds(lambda one, other, within, same: {'after': one, 'unless': other, 'within': within, 'same_symbol': same}, _EVENT, st.one_of(_EVENT, st.just(MINUTE)), _WITHIN, _SAME)
_FROM_THE_CLOCK = st.builds(lambda other, within: {'after': MINUTE, 'unless': other, 'within': within}, _EVENT, _WITHIN)
_JOIN = st.builds(lambda how, one, other, within, same: {how: [one, other], 'within': within, 'same_symbol': same}, st.sampled_from(['all', 'then']), _EVENT, _EVENT, _WITHIN, _SAME)
_COUNT = st.builds(lambda what, times, within, more: {'count': what, 'times': times, 'within': within, 'same_symbol': False, **more}, _EVENT, st.integers(2, 3), _WITHIN, st.sampled_from([{}, {'distinct': 'strategy'}]))
_ONE = st.one_of(_NO, _AFTER, _FROM_THE_CLOCK, _JOIN, _COUNT, st.just(MINUTE))
_CONDITION = st.one_of(_ONE, st.builds(lambda one, other: {'any': [one, other]}, _NO, st.one_of(_NO, _AFTER, st.just(MINUTE))))
_HAPPENED = st.lists(st.tuples(st.integers(1, LASTS - 10), st.sampled_from(['a', 'b', 'filled', 'cancelled']), st.integers(1, 2)), max_size=14)


def _fires(when, happened, wakes, cooldown, lives):
    """When it fired, in seconds after it was set: ``wakes`` are the seconds at which the service looks, after a restart each
    but where it is every second."""
    fired, real = [], TriggerBook._found
    with tempfile.TemporaryDirectory() as directory:
        path = str(Path(directory) / 'triggers.sqlite')
        TriggerBook._found = lambda self, trigger, events, at, *more: fired.append(at - T0) or real(self, trigger, events, at, *more)
        try:
            book = TriggerBook(path)
            book.add('default', 't', {'when': when, 'expires_s': lives, 'repeat': True, 'cooldown_s': cooldown or None}, T0)
            read = 0
            for woken in wakes:
                if len(wakes) < LASTS:
                    book.close()
                    book = TriggerBook(path)
                now = T0 + woken
                while read < len(happened) and happened[read][0] <= woken:
                    second, what, number = happened[read]
                    kind = {'kind': 'signal', 'strategy': what} if what in 'ab' else {'kind': what, 'order_id': number, 'strategy': 'x'}
                    book.event(T0 + second, now, number, {**kind, 'symbol': f'S{number}', 'action': 'BUY'}, place=None)
                    read += 1
                book.tick(now + 0.5, now + 0.5)
            book.close()
        finally:
            TriggerBook._found = real
    return fired


@settings(max_examples=250, deadline=None)
@given(_CONDITION, _HAPPENED, st.lists(st.integers(1, LASTS), max_size=4), st.sampled_from([0, 25]), st.sampled_from([200, LASTS + 100]))
def test_a_trigger_fires_at_the_same_moments_whether_somebody_looked_all_the_time_or_not(when, happened, wakes, cooldown, lives):
    """The same moments, not the same order of telling: a time is told at once, and a silence that was over a second before it
    is known two seconds after it. Which of the two a rest leaves out depends on that."""
    assume(not (cooldown and MINUTE in when.get('any', []) and len(when['any']) == 2))
    happened = sorted(happened)
    live = _fires(when, happened, range(1, LASTS + 1), cooldown, lives)
    assert sorted(_fires(when, happened, sorted({*wakes, LASTS}), cooldown, lives)) == sorted(live)
    assert all(0 <= at <= lives for at in live)


# ── a disk that fails now and then ───────────────────────────────────────────

_NUMBER = st.sampled_from([90.0, 95.0, 97.0, 99.0, 100.0, 101.0, 103.0, 105.0, 110.0])
_TEST = st.sampled_from([{'above': 100}, {'below': 100}, {'falls_pct': 3}, {'rises_pct': 3}, {'falls_pct': 3, 'within': 20}, {'rises_pct': 5, 'within': 20}, {'moves_pct': 4}])
_PRICE = st.builds(lambda symbol, test: {'price': symbol, **test}, st.sampled_from(['F', 'G']), _TEST)
_STATE = st.builds(lambda symbol, test: {'price': symbol, **test}, st.sampled_from(['F', 'G']), st.sampled_from([{'above': 100}, {'below': 100}]))
_THING = st.one_of(_PRICE, st.just(A), st.just(FILLED))
_OF_PRICES = st.one_of(
    _PRICE, st.builds(lambda one, other: {'any': [one, other]}, _THING, _THING), st.builds(lambda one, state: {'on': one, 'while': state}, st.one_of(_THING, st.just(MINUTE)), _STATE),
    st.builds(lambda how, one, other, within: {how: [one, other], 'within': within, 'same_symbol': False}, st.sampled_from(['all', 'then']), _THING, st.one_of(_THING, st.just(MINUTE)), st.integers(5, 90)),
    st.builds(lambda one, other, within: {'after': one, 'unless': other, 'within': within, 'same_symbol': False}, _THING, _THING, st.integers(3, 60)), st.builds(lambda what: {'no': what, 'for': 25}, _THING))
_STEPS = st.lists(st.tuples(st.integers(0, 20), st.sampled_from(['F', 'G', 'a', 'filled', 'time']), _NUMBER, st.integers(0, 12)), max_size=25)


class _Full(Exception):
    pass


def _tells(when, steps, cooldown, fails):
    """What it tells: when, and what happened. With ``fails`` the write of that number of each step fails, and the step is tried again."""
    told = []
    with tempfile.TemporaryDirectory() as directory:
        book = TriggerBook(str(Path(directory) / 'triggers.sqlite'))
        try:
            names = [leaf.subject for leaf in leaves(parse(when))]
            book.add('default', 't', {'when': when, 'expires_s': 5000, 'repeat': True, 'cooldown_s': cooldown or 0, 'when_busy': 'queue:500',
                                      'listings': {str(index): {'conId': 5 if name == 'F' else 6} for index, name in enumerate(names) if name in 'FG'}}, T0)
            now = T0
            for number, (later, what, price, fault) in enumerate(steps):
                now += later

                def step():
                    if what in 'FG':
                        return book.level(now, 5 if what == 'F' else 6, 'price', price, {'kind': 'price', 'symbol': what, 'price': price})
                    if what == 'time':
                        return book.tick(now, now)
                    return book.event(now, now, 5, {'kind': 'signal', 'strategy': 'a', 'symbol': 'F'} if what == 'a' else {'kind': what, 'order_id': 1, 'strategy': 'x', 'symbol': 'F'}, number + 1)
                if fails:
                    left, write = [fault], book.db

                    class Failing:
                        def __getattr__(self, name):
                            return getattr(write, name)

                        def execute(self, line, *more):
                            if line.split()[0] in ('BEGIN', 'INSERT', 'UPDATE', 'DELETE', 'COMMIT'):
                                left[0] -= 1
                                if left[0] == 0:
                                    raise _Full(line)
                            return write.execute(line, *more)
                    book.db = Failing()
                    try:
                        step()
                        continue
                    except _Full:
                        pass
                    finally:
                        book.db = write
                step()
            book.tick(now + 200, now + 200)
            for (content,) in book.db.execute('SELECT events FROM inbox ORDER BY id').fetchall():
                told += [(found['at'], [(event.get('kind'), event['at'], event.get('price'), event.get('was')) for event in found['events']]) for found in json.loads(content)]
        finally:
            book.close()
    return told


@settings(max_examples=150, deadline=None)
@given(_OF_PRICES, _STEPS, st.sampled_from([0, 15]))
def test_a_disk_that_fails_now_and_then_changes_nothing(when, steps, cooldown):
    assert _tells(when, steps, cooldown, True) == _tells(when, steps, cooldown, False)
