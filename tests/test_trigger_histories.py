"""The same history, read as it comes and read after an outage: a trigger fires at the same moments.

Rows of the logs are read late after a restart, and the moments of a clock come all at once. What was
decided must not depend on that (trader/triggers/book.py). Prices are not here: what they do while
nobody listens is lost, and said (`not_known`).
"""

import tempfile
from pathlib import Path

from hypothesis import assume, given, settings, strategies as st

from trader.triggers.book import TriggerBook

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
        TriggerBook._found = lambda self, trigger, events, at, now, not_known=(): fired.append(at - T0) or real(self, trigger, events, at, now, not_known)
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
