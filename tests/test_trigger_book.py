"""The triggers and the inbox (trader/triggers/book.py): what fires, what is kept and what is given.

Time is handed in. The conditions themselves are tests/test_trigger_conditions.py. Many of these cases
were found by a review of the first version that ran it (2026-12-23) and are named after what it saw.
"""

import datetime as dt
import itertools
import json
import sqlite3

import pytest

from trader.triggers import book as books
from trader.triggers.book import TriggerBook, when_busy
from trader.triggers.conditions import leaves, parse

T0 = 1_000_000.0
SIGNAL, FILLED = {'signal': 'any'}, {'order': 'filled'}


@pytest.fixture
def book(tmp_path):
    book = TriggerBook(str(tmp_path / 'triggers.sqlite'))
    yield book
    book.close()


def _add(book, name='t', when=SIGNAL, agent='default', now=T0, since=None, **more):
    return book.add(agent, name, {'when': when, 'expires_s': 3600, **more}, now, since)


def _signal(book, at, symbol='AAPL', conid=1, strategy='orb', action='BUY', now=None, place=None):
    return book.event(at, at if now is None else now, conid, {'kind': 'signal', 'strategy': strategy, 'symbol': symbol, 'action': action, 'price': 10.0}, place)


def _fill(book, at, symbol='AAPL', conid=1, now=None, place=None):
    return book.event(at, at if now is None else now, conid, {'kind': 'filled', 'strategy': 'global', 'symbol': symbol, 'action': 'BUY', 'price': 10.0, 'quantity': 1, 'order_id': 7}, place)


def _price(book, at, price, conid=5, symbol='F'):
    return book.level(at, conid, 'price', price, {'kind': 'price', 'symbol': symbol, 'price': price})


def _taken(book, now, agent='default'):
    call, _why = book.take(agent, now)
    return None if call is None else [(signal['trigger'], signal['merged']) for signal in call['signals']]


def _symbols(call):
    return [event['symbol'] for signal in call['signals'] for found in signal['found'] for event in found['events']]


# ── registering ──────────────────────────────────────────────────────────────

@pytest.mark.parametrize('more, says', [
    ({'name': ''}, 'letters, digits'), ({'name': 'a b'}, 'letters, digits'), ({'agent': '../x'}, 'letters, digits'), ({'expires_s': None}, 'when it expires'),
    ({'expires_s': 91 * 86400}, 'at most 90d'), ({'expires_s': float('nan')}, 'when it expires'), ({'cooldown_s': 60}, 'trigger that repeats'), ({'priority': 1.5}, 'whole number'),
    ({'when_busy': 'keep'}, 'latest, batch'), ({'when_busy': 'queue:0'}, 'latest, batch'), ({'when_busy': 'batch:2:x'}, 'latest, batch'), ({'when_busy': 'batch:2h'}, 'latest, batch'),
    ({'when': FILLED, 'when_busy': 'drop'}, 'loses signals'), ({'when': {'any': [SIGNAL, {'position': 'any', 'loses_pct': 1}]}, 'when_busy': 'latest'}, 'loses signals')])
def test_what_is_not_registered(book, more, says):
    with pytest.raises(ValueError, match=says):
        _add(book, **more)
    assert book.active() == [] and book.listed(None, True) == []


@pytest.mark.parametrize('when, stated, answer', [
    ({'price': 'F', 'above': 1}, '', {'how': 'latest'}), (SIGNAL, '', {'how': 'batch', 'seconds': 2.0, 'max': 20}), (SIGNAL, 'batch:30:5', {'how': 'batch', 'seconds': 30.0, 'max': 5}),
    (SIGNAL, 'batch:1m', {'how': 'batch', 'seconds': 60.0, 'max': 20}), (SIGNAL, 'queue:3', {'how': 'queue', 'max': 3}), (FILLED, 'queue', {'how': 'queue', 'max': 500}), (SIGNAL, 'DROP', {'how': 'drop'})])
def test_what_becomes_of_a_signal_while_the_agent_is_busy(when, stated, answer):
    assert when_busy(stated, leaves(parse(when))) == answer


def test_a_name_is_one_active_trigger_of_one_agent(book):
    _add(book)
    _add(book, agent='other')
    with pytest.raises(ValueError, match='has an active trigger called'):
        _add(book, name=' t ', agent=' default ')            # one spelling: spaces around a name are nobody else's
    book.remove(' default', 't ')
    _add(book)
    with pytest.raises(ValueError, match='there are: t'):
        book.remove('default', 'x')


def test_there_are_only_so_many_and_all_are_listed(book, monkeypatch):
    monkeypatch.setattr(books, 'MAX_TRIGGERS', 70)
    for number in range(70):
        _add(book, f't{number}')
    with pytest.raises(ValueError, match='the most there can be'):
        _add(book, 'one-more')
    assert len(book.listed(None, False)) == 70


# ── firing ───────────────────────────────────────────────────────────────────

def test_a_trigger_fires_once_and_one_that_repeats_rests(book):
    _add(book, 'once')
    _add(book, 'again', repeat=True, cooldown_s=60)
    assert _signal(book, T0 + 1) == ['once', 'again'] and _signal(book, T0 + 2) == [] and _signal(book, T0 + 62) == ['again']
    assert [(each['name'], each['state'], each['fired']) for each in book.listed(None, True)] == [('again', 'active', 2), ('once', 'fired', 1)]


def test_a_price_that_trembles_around_its_level_fires_once_a_minute(book):
    price = _add(book, when={'price': 'F', 'above': 10}, repeat=True)
    both = _add(book, 'both', when={'any': [SIGNAL, {'price': 'F', 'above': 10}]}, repeat=True)
    assert (price.spec['cooldown_s'], both.spec['cooldown_s']) == (60.0, 0.0)            # a signal is not to be missed
    assert _add(book, 'stated', when={'price': 'F', 'above': 10}, repeat=True, cooldown_s=5).spec['cooldown_s'] == 5.0


def test_a_price_fires_when_it_gets_there(book):
    _add(book, when={'price': 'F', 'above': 10}, listings={'0': {'conId': 5}}, repeat=True, cooldown_s=0)
    prices = [(5, 9.0), (6, 11.0), (5, 10.0), (5, 12.0), (5, 9.5), (5, 10.5)]
    assert [_price(book, T0 + n, price, conid) for n, (conid, price) in enumerate(prices)] == [[], [], ['t'], [], [], ['t']]
    call, _ = book.take('default', T0 + 9)
    assert call['signals'][0]['found'][-1]['events'] == [{'kind': 'price', 'symbol': 'F', 'price': 10.5, 'was': 9.5, 'at': T0 + 5}] and call['signals'][0]['merged'] == 2


def test_any_holding_is_each_holding(book):
    _add(book, when={'position': 'any', 'loses_pct': 5}, repeat=True, cooldown_s=0)
    _add(book, 'one', when={'position': 'F', 'loses_pct': 5}, repeat=True, cooldown_s=0)

    def day(conid, symbol, pct):
        return book.level(T0, conid, 'position', pct, {'symbol': symbol, 'day_pct': pct})
    assert [day(1, 'F', -1), day(2, 'GM', -1), day(1, 'F', -6), day(2, 'GM', -6), day(1, 'F', -7)] == [[], [], ['t', 'one'], ['t'], []]


def test_what_a_move_counts_from_is_the_same_in_the_file_and_in_memory(tmp_path):
    """100 -> 115 -> 130 while it rested left 130 in memory and 115 in the file: only a restart told of the rest."""
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    _add(book, when={'price': 'F', 'moves_pct': 10}, listings={'0': {'conId': 5}}, repeat=True, cooldown_s=60)
    assert [_price(book, T0 + n, price) for n, price in enumerate((100.0, 115.0, 130.0, 130.0))] == [[], ['t'], [], []]
    kept = json.loads(book.db.execute('SELECT watched FROM triggers').fetchone()[0])
    assert kept == {**book.active()[0].watched, 'last:0': 115.0} == {'0': 115.0, 'since:0': T0, 'last:0': 115.0}
    assert _price(book, T0 + 62, 130.0) == ['t']                    # and what is left of the move is told after the rest
    book.close()


# ── restarts and faults ──────────────────────────────────────────────────────

def test_a_restart_forgets_nothing_that_matters(tmp_path):
    """The first half of a join, on which side of a level a price was, what waits, and what is not done."""
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    _add(book, 'join', when={'then': [SIGNAL, FILLED], 'within': '10m'})
    _add(book, 'level', when={'price': 'F', 'above': 10}, listings={'0': {'conId': 5}}, repeat=True, cooldown_s=0)
    _signal(book, T0)
    for price in (11.0, 9.0, 9.1):
        _price(book, T0, price)
    book.close()
    book = TriggerBook(path)
    assert _fill(book, T0 + 5) == ['join'] and _price(book, T0 + 6, 10.0) == ['level']
    given, _ = book.take('default', T0 + 9)
    book.close()
    book = TriggerBook(path)
    again, _ = book.take('default', T0 + 10)
    assert again == {**given, 'again': True, 'begun': 1} and [each['name'] for each in book.listed(None, False)] == ['level']
    book.close()


class _Broken:
    """The database, until its nth write."""

    def __init__(self, real, writes):
        self.real, self.left = real, writes

    def __getattr__(self, name):
        return getattr(self.real, name)

    def execute(self, sql, *args):
        if not sql.startswith(('SELECT', 'BEGIN', 'COMMIT', 'ROLLBACK')):
            self.left -= 1
            if self.left < 0:
                raise sqlite3.OperationalError('disk I/O error')
        return self.real.execute(sql, *args)


@pytest.mark.parametrize('policy', ['queue:1', 'batch:0.5:2', 'latest'])
def test_a_fault_at_any_write_leaves_the_event_undone_and_it_is_read_again(tmp_path, policy):
    """The first version wrote the firing, the queue and the place in the log one by one: broken in between, the same
    row made two calls, or the queue lost one of its own without a word."""
    def state(book):
        trigger = book.active()[0]
        return (book.place('signal'), [tuple(row) for row in book.db.execute('SELECT first_at, merged, events FROM inbox ORDER BY id')], trigger.fired, trigger.dropped,
                [(each.at, each.spent) for each in trigger.happened])
    reached = set()
    for writes in itertools.count():
        path = str(tmp_path / f'{writes}.sqlite')
        book = TriggerBook(path)
        _add(book, repeat=True, when_busy=policy)
        _signal(book, T0, place=7)
        before = state(book)
        book.db = _Broken(real := book.db, writes)
        try:
            _signal(book, T0 + 1, 'GM', 2, place=8)
            broke = False
        except sqlite3.OperationalError:
            broke = True
        book.db = real
        if broke:
            assert state(book) == before
            book.close()
            book = TriggerBook(path)
            assert state(book) == before
            _signal(book, T0 + 1, 'GM', 2, place=8)
        reached.add(json.dumps(state(book)))
        book.close()
        if not broke:
            break
    assert writes > 4 and len(reached) == 1


def test_a_trigger_is_told_nothing_that_was_there_before_it(book):
    """The place in the log is everybody's, the beginning each trigger's own: a second one neither hears of old rows
    nor moves the first one past rows that were not read yet."""
    _add(book, 'first', repeat=True, when_busy='queue', since={'signal': 10, 'order': 99})
    _add(book, 'second', repeat=True, when_busy='queue', since={'signal': 11, 'order': 0})
    assert _signal(book, T0, place=10) == [] and _signal(book, T0, place=11) == ['first'] and _signal(book, T0, place=12) == ['first', 'second']


# ── something that does NOT happen ───────────────────────────────────────────

NO_FILL = {'after': SIGNAL, 'unless': FILLED, 'within': 60}


def test_something_that_does_not_follow_fires_by_itself(book):
    _add(book, when=NO_FILL, repeat=True)
    _signal(book, T0)
    _signal(book, T0 + 1, 'GM', 2)
    _fill(book, T0 + 30)
    assert book.tick(T0 + 63, T0 + 62) == [] and book.tick(T0 + 64, T0 + 64) == ['t'] and book.tick(T0 + 65, T0 + 65) == []
    call, _ = book.take('default', T0 + 99)
    assert _symbols(call) == ['GM'] and call['signals'][0]['found'][0]['at'] == T0 + 61


def test_what_was_not_read_yet_is_not_taken_for_nothing(book):
    """A log that is locked or behind by a page says nothing about what did not happen."""
    _add(book, when=NO_FILL, repeat=True)
    _signal(book, T0, place=1)
    assert book.tick(T0 + 1000) == []                                        # the log was not read since
    assert _fill(book, T0 + 5, now=T0 + 1000, place=2) == []
    assert book.tick(T0 + 1000, T0 + 1000) == [] and book.active()[0].fired == 0


def test_a_row_from_before_the_end_that_is_read_after_it_still_fires(book):
    _add(book)
    assert book.tick(T0 + 5000) == [] and len(book.active()) == 1            # it cannot be over before the log was read that far
    assert _signal(book, T0 + 3599, now=T0 + 5000) == ['t']
    call, _ = book.take('default', T0 + 5003)
    assert call['signals'][0]['found'][0]['events'][0]['at'] == T0 + 3599    # when it happened, not when it was read


def test_a_trigger_that_expired_does_not_fire_and_is_said_to_have_expired(book):
    _add(book)
    assert _signal(book, T0 + 3600) == [] and book.tick(T0 + 3603, T0 + 3603) == [] and book.active() == []
    assert book.listed(None, True)[0]['state'] == 'expired' and book.listed(None, False) == []
    assert book.expired_lately('default', T0 + 3700) == [{'trigger': 't', 'expired_at': T0 + 3600}]


def test_the_next_call_names_what_ran_out_since_the_last_one(book):
    """A desk asked to be called at 09:40 if SMH stood below 452 then. It did not, nobody said so, and the next call, an hour later, did not say it either."""
    _add(book, 'watch', when={'price': 'F', 'below': 9})
    _add(book, 'other', agent='somebody')
    _add(book, 'long', expires_s=9000)
    book.tick(T0 + 3603, T0 + 3603)
    assert book.take('default', T0 + 3604) == (None, None)                                # running out calls nobody
    _signal(book, T0 + 4000)
    call, _ = book.take('default', T0 + 4003)
    assert call['expired'] == [{'trigger': 'watch', 'expired_at': T0 + 3600, 'fired': 0, 'when': {'price': 'F', 'below': 9}}]
    assert book.take('default', T0 + 4004)[0]['expired'] == call['expired']               # given again, it is the same call
    book.done('default', call['call'], '', T0 + 4005)
    _add(book, 'more', now=T0 + 4006)
    _signal(book, T0 + 4010)
    assert 'expired' not in book.take('default', T0 + 4013)[0]                            # it is said once


def test_one_that_repeats_and_ran_out_is_named_with_how_often_it_fired(book):
    _add(book, 'often', repeat=True)
    _signal(book, T0 + 5)
    call, _ = book.take('default', T0 + 8)
    book.done('default', call['call'], '', T0 + 9)
    _add(book, 'once', now=T0 + 10, expires_s=9000)
    book.tick(T0 + 3603, T0 + 3603)
    _signal(book, T0 + 4000)
    assert [(each['trigger'], each['fired']) for each in book.take('default', T0 + 4003)[0]['expired']] == [('often', 1)]


def test_more_than_a_call_names_are_named_by_the_next(book):
    for number in range(45):
        _add(book, f'watch{number}', when={'price': 'F', 'below': 9}, expires_s=1000 + number)
    book.tick(T0 + 3000, T0 + 3000)
    named_, calls = [], []
    for number in range(4):
        _add(book, f'go{number}', now=T0 + 3000 + 100 * number, expires_s=9000)
        _signal(book, T0 + 3010 + 100 * number)
        call, _ = book.take('default', T0 + 3020 + 100 * number)
        calls.append(len(call.get('expired', [])))
        named_ += [each['trigger'] for each in call.get('expired', [])]
        book.done('default', call['call'], '', T0 + 3021 + 100 * number)
    assert calls == [20, 20, 5, 0] and sorted(named_) == sorted(f'watch{number}' for number in range(45)) and named_[0] == 'watch44'


def test_one_that_was_set_anew_is_not_said_to_be_over(book):
    _add(book, 'watch', when={'price': 'F', 'below': 9})
    _add(book, 'long', expires_s=9000)
    book.tick(T0 + 3603, T0 + 3603)
    _add(book, 'watch', when={'price': 'F', 'below': 9}, now=T0 + 3700)
    _signal(book, T0 + 4000)
    assert 'expired' not in book.take('default', T0 + 4003)[0]


def test_what_was_removed_or_fired_did_not_run_out(book):
    _add(book, 'gone')
    _add(book, 'fires')
    _add(book, 'last', expires_s=9000, when={'price': 'F', 'below': 9})
    book.remove('default', 'gone')
    _signal(book, T0 + 5)
    call, _ = book.take('default', T0 + 8)
    assert [each['trigger'] for each in call['signals']] == ['fires'] and 'expired' not in call


def test_what_was_due_before_the_next_event_is_told_before_it(book):
    """An A at 0, its 60 s over, and the next A at 61.1 came before the clock was looked at: the first one vanished."""
    _add(book, when=NO_FILL, repeat=True)
    _signal(book, T0)
    book.tick(T0 + 61.5, T0 + 61.5)                                                     # known only up to 59.5
    assert _signal(book, T0 + 61.1, 'GM', 2, now=T0 + 63.5) == []
    assert book.tick(T0 + 63.6, T0 + 63.6) == ['t'] and _symbols(book.take('default', T0 + 66)[0]) == ['AAPL']


def test_what_would_be_due_after_the_end_does_not_fire(book):
    _add(book, when=NO_FILL, expires_s=30)
    _signal(book, T0)
    assert book.tick(T0 + 200, T0 + 200) == [] and book.listed(None, True)[0]['state'] == 'expired'


def test_what_a_match_used_still_stands_in_the_way_of_another(book):
    """any(a signal that nothing follows, a fill): the fill that was told of is still the fill that followed."""
    _add(book, when={'any': [NO_FILL, FILLED]}, repeat=True)
    _signal(book, T0)
    assert _fill(book, T0 + 5) == [] and book.tick(T0 + 100, T0 + 100) == ['t'] and book.active()[0].fired == 1       # told when it is known what came before it
    assert [event['kind'] for event in _events(book, T0 + 103)] == ['filled']


# ── the inbox ────────────────────────────────────────────────────────────────

def test_signals_of_one_moment_are_one_call_and_priority_orders_them(book):
    _add(book, 'low', when_busy='latest')
    _add(book, 'high', priority=5, when_busy='latest')
    _signal(book, T0)
    assert _taken(book, T0) == [('high', 1), ('low', 1)]


def test_what_is_a_call_of_its_own_is_not_overtaken_by_less(book):
    """10 (latest), 5 (queue), 1 (latest): the first version gave 10 and 1 together, and 5 after them."""
    for name, priority, policy in (('ten', 10, 'latest'), ('five', 5, 'queue'), ('one', 1, 'latest')):
        _add(book, name, priority=priority, when_busy=policy)
    _signal(book, T0)
    given = []
    for number in (1, 2, 3):
        given.append(_taken(book, T0))
        book.done('default', number, now=T0)
    assert given == [[('ten', 1)], [('five', 1)], [('one', 1)]]


def test_a_batch_is_held_from_its_first_signal_until_it_is_full(book):
    _add(book, repeat=True, when_busy='batch:10:3')
    _signal(book, T0)
    _signal(book, T0 + 9)
    assert _taken(book, T0 + 9.9) is None and _taken(book, T0 + 10) == [('t', 2)]
    book.done('default', 1)
    for _ in range(3):
        _signal(book, T0 + 20)
    assert _taken(book, T0 + 20) == [('t', 3)]


def test_a_batch_of_one_waits_for_nothing(book):
    _add(book, when_busy='batch:60:1')
    _signal(book, T0)
    assert _taken(book, T0) == [('t', 1)]


def test_a_batch_that_nobody_collects_is_followed_by_another(book):
    """batch:2:2 with signals at 1, 2, 6 and 7: one entry of four, of which two were in it."""
    _add(book, repeat=True, when_busy='batch:2:2')
    for second, symbol in ((1, 'A'), (2, 'B'), (6, 'C'), (7, 'D')):
        _signal(book, T0 + second, symbol)
    call, _ = book.take('default', T0 + 9)
    assert [(each['merged'], [event['symbol'] for found in each['found'] for event in found['events']]) for each in call['signals']] == [(2, ['A', 'B']), (2, ['C', 'D'])]


@pytest.mark.parametrize('policy, calls, dropped', [('latest', [[('t', 1)], [('t', 3)]], 0), ('batch:1', [[('t', 1)], [('t', 1), ('t', 1), ('t', 1)]], 0), ('batch:5', [[('t', 1)], [('t', 3)]], 0),
                                                    ('drop', [[('t', 1)]], 3), ('queue', [[('t', 1)]] * 4, 0), ('queue:2', [[('t', 1)]] * 3, 1)])
def test_what_comes_while_a_call_is_not_done(book, policy, calls, dropped):
    _add(book, repeat=True, when_busy=policy)
    _signal(book, T0)
    given, told = [_taken(book, T0 + 5)], 0
    for number in (6, 7, 8):
        _signal(book, T0 + number, symbol=f'S{number}')
    for number in range(1, 9):
        book.done('default', number)
        call, _ = book.take('default', T0 + 20 + number)
        if call is None:
            break
        given.append([(signal['trigger'], signal['merged']) for signal in call['signals']])
        told += sum(each['signals'] for each in call.get('dropped', []))
    assert given == calls and book.active()[0].dropped == dropped
    if policy == 'latest':
        assert _symbols(book.calls(None)[0]) == ['S8']
    if dropped and policy != 'drop':
        assert told == dropped


def test_what_was_dropped_is_said_with_the_next_call(book):
    _add(book, repeat=True, when_busy='drop')
    _signal(book, T0)
    _taken(book, T0)
    _signal(book, T0 + 1)
    book.done('default', 1, 'nothing to do', T0 + 2)
    _signal(book, T0 + 3)
    call, _ = book.take('default', T0 + 3)
    assert call['dropped'] == [{'trigger': 't', 'signals': 1}]
    book.done('default', call['call'])
    _signal(book, T0 + 4)
    assert 'dropped' not in book.take('default', T0 + 4)[0]
    assert [(each['call'], each['outcome']) for each in book.calls('default')] == [(3, ''), (2, ''), (1, 'nothing to do')]


def test_what_was_dropped_last_is_said_when_nothing_else_will_come(book):
    _add(book, repeat=True, when_busy='drop')
    _signal(book, T0)
    _taken(book, T0)
    _signal(book, T0 + 1)
    book.done('default', 1, now=T0 + 2)
    assert book.take('default', T0 + 2) == (None, None)                    # more may come
    book.tick(T0 + 4000, T0 + 4000)
    call, _ = book.take('default', T0 + 4000)
    assert (call['signals'], call['dropped']) == ([], [{'trigger': 't', 'signals': 1}])


@pytest.mark.parametrize('policy', ['latest', 'queue'])
def test_removed_before_it_was_told_it_says_how_much(book, policy):
    _add(book, repeat=True, when_busy=policy)
    _signal(book, T0)
    _signal(book, T0 + 1)
    trigger, untold = book.remove('default', 't')
    assert (trigger.fired, untold) == (2, 2) and book.take('default', T0) == (None, None)


def test_a_call_is_given_until_it_is_done(book):
    _add(book, when_busy='latest')
    _signal(book, T0)
    first, _ = book.take('default', T0)
    again, _ = book.take('default', T0 + 1)
    assert (first['again'], again['again'], again['call'], again['signals']) == (False, True, first['call'], first['signals'])
    with pytest.raises(ValueError, match='was given no call 9'):
        book.done('default', 9)
    with pytest.raises(ValueError, match='other was given no call'):
        book.done('other', first['call'])
    book.done('default', first['call'])
    assert book.take('default', T0 + 2) == (None, None)


def test_handed_over_is_not_begun(book):
    """A call whose answer was lost, and one that somebody may have traded on, are two things."""
    _add(book, when_busy='latest')
    _signal(book, T0)
    first, _ = book.take('default', T0, by='run:a')
    lost, _ = book.take('default', T0 + 1, by='run:a')
    assert (first['begun'], lost['begun'], lost['again']) == (0, 0, True)
    assert book.begin('default', 1, 'run:a', T0 + 2) and book.begin('default', 1, 'run:a', T0 + 3)            # the answer was lost: asked again
    assert book.take('default', T0 + 4, by='run:b')[0]['begun'] == 1 and book.begin('default', 1, 'run:b', T0 + 4)            # once more, to put right what was left
    assert not book.begin('default', 1, 'run:c', T0 + 5)                                                                      # and not a third time
    book.done('default', 1, 'x', T0 + 6)
    assert not book.begin('default', 1, 'run:b', T0 + 7)


def test_a_session_that_waits_begins_what_it_is_given(book):
    _add(book, when_busy='latest')
    _signal(book, T0)
    assert book.take('default', T0)[0]['begun'] == 0 and book.take('default', T0 + 1, by='wait:2')[0]['begun'] == 1
    assert book.take('default', T0 + 2, by='run:a')[0]['begun'] == 1 and book.begin('default', 1, 'run:a', T0 + 3)            # its answer was lost: it is told again


def test_an_agent_is_called_so_often_and_is_told_what_waits(book):
    _add(book, repeat=True, when_busy='latest')
    assert book.limits('default') == {'max_per_day': 200, 'min_gap_s': 0.0} and book.limits('default', 2, 10) == {'max_per_day': 2, 'min_gap_s': 10.0}

    def called(at):
        _signal(book, at)
        call, why = book.take('default', at)
        if call:
            book.done('default', call['call'])
        return why
    assert [called(T0), called(T0 + 9), called(T0 + 10)] == [None, '1 signal(s) wait: the next call is 1 s away (the gap between two)', None]
    assert '2 calls in 24 hours' in called(T0 + 30) and called(T0 + 86401) is None
    with pytest.raises(ValueError, match='1 to 10000'):
        book.limits('default', 0)


def test_a_full_inbox_is_still_given(book):
    """66 queues of 500 made a question with 33,000 parts, which SQLite refuses: nothing was ever given again."""
    _add(book, repeat=True, when_busy='queue:500')
    with book._whole():
        book.db.executemany('INSERT INTO inbox (trigger_id, agent, priority, how, first_at, last_at, ready_at, events) VALUES (1, \'default\', 0, ?, 0, 0, 0, ?)', [
            (how, json.dumps([{'at': T0, 'events': [], 'of': 0}])) for how in ['batch'] * 40_000])
    call, _ = book.take('default', T0)
    assert len(call['signals']) == books.MAX_CHOSEN and book.waiting('default') == 40_000 - books.MAX_CHOSEN


def test_what_is_over_is_forgotten_after_ninety_days(book):
    _add(book, when_busy='latest')
    _signal(book, T0)
    _taken(book, T0)
    _add(book, 'open', when_busy='latest')
    _signal(book, T0 + 1)
    book.done('default', 1, 'x', T0 + 1)
    later = T0 + books.KEPT_S + 90_000
    book.tick(later)
    assert book.calls(None) == [] and [each['name'] for each in book.listed(None, True)] == ['open']
    assert book.take('default', later)[0]['dropped'] == [{'trigger': 'open', 'signals': 1}]                 # nobody collected it for as long: that is said


def test_a_storm_is_bounded_and_counted(book, monkeypatch):
    monkeypatch.setattr(books, 'MAX_KEPT', 5)
    _add(book, when={'then': [SIGNAL, FILLED], 'within': '10m'}, repeat=True)
    for number in range(9):
        _signal(book, T0 + number, conid=number + 1)
    trigger = book.active()[0]
    assert len(trigger.happened) == 5 == book.db.execute('SELECT COUNT(*) FROM happened').fetchone()[0] and trigger.dropped == 4


@pytest.mark.parametrize('question', ['SELECT * FROM inbox WHERE agent = ? AND call_id IS NULL AND ready_at <= 1 ORDER BY priority DESC, id LIMIT 50',
                                      'SELECT * FROM calls WHERE agent = ? AND done_at IS NULL ORDER BY id LIMIT 1', 'SELECT COUNT(*) FROM calls WHERE agent = ? AND given_at > 1',
                                      'SELECT id FROM inbox WHERE trigger_id = ? AND call_id IS NULL ORDER BY id'])
def test_no_question_of_every_second_reads_a_whole_table(book, question):
    plan = [row[3] for row in book.db.execute(f'EXPLAIN QUERY PLAN {question}', ['x'])]
    assert all('USING' in step and 'INDEX' in step and 'SCAN' not in step for step in plan if 'TEMP B-TREE' not in step), plan


# ── the second review (2026-12-23) ───────────────────────────────────────────

def test_a_full_disk_leaves_every_trigger_as_it_was(tmp_path):
    """SQLite rolls back by itself then; the ROLLBACK of ours failed, and memory kept what the file had not."""
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    for number in range(4):
        _add(book, f't{number}', when_busy='queue', note='x' * 1500)
    pages = book.db.execute('PRAGMA page_count').fetchone()[0]
    book.db.execute(f'PRAGMA max_page_count = {pages}')
    with pytest.raises(sqlite3.OperationalError, match='full'):
        for number in range(200):
            book.event(T0 + number, T0 + number, 1, {'kind': 'signal', 'strategy': 'orb', 'symbol': 'F' * 3000, 'action': 'BUY'}, place=number + 1)
    assert not book.db.in_transaction
    in_memory = sorted(each.name for each in book.active())
    assert in_memory == sorted(row[0] for row in book.db.execute("SELECT name FROM triggers WHERE state = 'active'")) == ['t0', 't1', 't2', 't3']
    book.db.execute('PRAGMA max_page_count = 1000000')
    assert len(_signal(book, T0 + 1, place=1)) == 4
    book.close()


def test_a_veto_at_the_very_end_of_the_time_is_a_veto(book):
    _add(book, when={'after': SIGNAL, 'unless': {'price': 'F', 'above': 10}, 'within': 60}, listings={'1': {'conId': 1}}, repeat=True)
    _signal(book, T0)
    book.level(T0 + 1, 1, 'price', 9.0, {'kind': 'price', 'symbol': 'AAPL'})
    book.level(T0 + 60, 1, 'price', 11.0, {'kind': 'price', 'symbol': 'AAPL'})
    assert book.tick(T0 + 99, T0 + 99) == [] and book.active()[0].fired == 0


def test_what_happens_while_a_trigger_rests_still_stands_in_the_way(book):
    """any(a BUY that no fill follows within 10 s, a SELL), resting for 5 s: the fill came while it rested, and was not kept."""
    _add(book, when={'any': [{'after': {'signal': 'any', 'action': 'BUY'}, 'unless': FILLED, 'within': 10}, {'signal': 'any', 'action': 'SELL'}]}, repeat=True, cooldown_s=5)
    assert (_signal(book, T0 + 1), _signal(book, T0 + 2, action='SELL'), _fill(book, T0 + 3)) == ([], [], [])
    assert book.tick(T0 + 50, T0 + 50) == ['t'] and [event['action'] for event in _events(book, T0 + 53)] == ['SELL']


@pytest.mark.parametrize('rests, told', [(0, ['A', 'B', 'C']), (1.5, ['A', 'C'])])
def test_what_was_due_is_told_in_the_order_in_which_it_was(book, rests, told):
    """Three that were due at 6, 7 and 8 and were looked at together came as 8, 7, 6; with a rest only the last was left."""
    _add(book, when={'after': SIGNAL, 'unless': FILLED, 'within': 5}, repeat=True, cooldown_s=rests, when_busy='queue')
    for number, symbol in enumerate('ABC', 1):
        _signal(book, T0 + number, symbol, number)
    book.tick(T0 + 20, T0 + 20)
    given = []
    while (call := book.take('default', T0 + 20)[0]) is not None:
        given += _symbols(call)
        book.done('default', call['call'])
    assert given == told


def test_rows_that_are_not_in_the_order_of_their_time_are_all_read_first(book):
    """signal@1, signal@20, fill@5 in the order of the log: at the second row it was "known" that nothing had followed the first."""
    absent = _add(book, 'absent', when={'after': SIGNAL, 'unless': FILLED, 'within': 5}, repeat=True)
    _add(book, 'pair', when={'then': [SIGNAL, FILLED], 'within': 10}, repeat=True)
    now = T0 + 25
    _signal(book, T0 + 1, now=now), _signal(book, T0 + 20, now=now)
    assert _fill(book, T0 + 5, now=now) == ['pair'] and absent.fired == 0
    assert book.tick(now + 10, now + 10) == ['absent'] and book.active()[0].fired == 1                       # the second one


def test_a_row_that_turns_up_after_all_was_read_counts_as_from_then(book):
    """What was decided stands, and the row is not lost: its own time is in the data."""
    _add(book, when={'then': [SIGNAL, FILLED], 'within': 30})
    book.tick(T0 + 100, T0 + 100)
    _signal(book, T0 + 1, now=T0 + 101)
    assert _fill(book, T0 + 110) == ['t']


def test_the_source_that_is_behind_is_waited_for(book):
    """Signals were read up to now, orders were not: whether a fill followed is not known."""
    _add(book, when=NO_FILL, repeat=True)
    _signal(book, T0)
    assert book.tick(T0 + 500, {'signal': T0 + 500}) == [] and book.tick(T0 + 501, {'signal': T0 + 501, 'order': T0 + 30}) == []
    assert book.tick(T0 + 502, {'order': T0 + 502}) == ['t']


def test_latest_is_the_newest_by_its_own_time(book):
    _add(book, repeat=True, when_busy='latest')
    _signal(book, T0 + 30, 'NEW', now=T0 + 40), _signal(book, T0 + 1, 'OLD', now=T0 + 40)
    signal = book.take('default', T0 + 40)[0]['signals'][0]
    assert ([event['symbol'] for found in signal['found'] for event in found['events']], signal['first_at'], signal['last_at'], signal['merged'], signal['not_shown']) == (['NEW'], T0 + 1, T0 + 30, 2, 1)


def test_a_batch_that_took_in_more_than_it_shows_says_how_many(book):
    _add(book, repeat=True, when_busy='batch:1:1')
    for number in range(books.MAX_BATCHES + 2):
        _signal(book, T0 + number, f'S{number}')
    last = book.take('default', T0 + 99)[0]['signals'][-1]
    assert (last['merged'], len(last['found']), last['not_shown']) == (3, 1, 2)


def test_a_loss_is_still_to_be_told_while_the_day_is_used_up(book):
    """`wait` said that nothing was watched and nothing waited, the runner ended, and the loss was told to nobody."""
    book.limits('default', 1)
    _add(book, repeat=True, when_busy='drop')
    _signal(book, T0)
    _taken(book, T0)
    _signal(book, T0 + 1)
    book.done('default', 1, now=T0 + 2)
    book.tick(T0 + 4000, T0 + 4000)
    assert book.active() == [] and book.waiting('default') == 1 and '1 calls in 24 hours' in book.take('default', T0 + 4000)[1]
    assert book.take('default', T0 + 90_000)[0]['dropped'] == [{'trigger': 't', 'signals': 1}] and book.waiting('default') == 0


def test_what_was_removed_untold_stays_in_the_record(book):
    _add(book, repeat=True, when_busy='queue')
    _signal(book, T0), _signal(book, T0 + 1)
    book.remove('default', 't')
    assert book.listed(None, True)[0]['dropped'] == 2 and book.take('default', T0 + 2) == (None, None) and book.waiting('default') == 0


def test_a_number_is_never_given_to_a_second_call(book):
    """After ninety days the calls were forgotten and began at 1 again: a late `--done 1` closed another one."""
    _add(book, when_busy='latest')
    _signal(book, T0)
    book.take('default', T0), book.done('default', 1, 'x', T0)
    later = T0 + books.KEPT_S + 90_000
    _add(book, 'later', now=later, when_busy='latest')
    book.tick(later, later)
    _signal(book, later + 1)
    assert book.take('default', later + 1)[0]['call'] == 2
    with pytest.raises(ValueError, match='was given no call 1'):
        book.done('default', 1)


def test_an_inbox_that_nobody_empties_does_not_grow_for_ever(book, monkeypatch):
    monkeypatch.setattr(books, 'MAX_WAITING', 3)
    for number in range(3):
        _add(book, f't{number}')
        _signal(book, T0 + number)
    with pytest.raises(ValueError, match='nobody collects them'):
        _add(book, 'one-more')
    later = T0 + books.KEPT_S + 90_000
    book.tick(later, later)
    call = book.take('default', later)[0]
    assert call['signals'] == [] and sum(each['signals'] for each in call['dropped']) == 3


def test_the_gap_is_between_two_beginnings(book):
    """Taken at 2, its data read until 42, and the next one began at 43 with a gap of 30."""
    book.limits('default', min_gap_s=30)
    _add(book, repeat=True, when_busy='queue')
    _signal(book, T0), _signal(book, T0 + 1)
    assert book.take('default', T0 + 2, by='run:a')[0]['call'] == 1 and book.begin('default', 1, 'run:a', T0 + 42)
    book.done('default', 1, now=T0 + 43)
    assert 'the next call is 29 s away' in book.take('default', T0 + 43, by='run:a')[1] and book.take('default', T0 + 72, by='run:a')[0]['call'] == 2


def test_who_takes_the_calls_outlives_a_restart(tmp_path):
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    book.reads('default', 'run:a', T0 + 180, T0, comes=True)
    book.close()
    book = TriggerBook(path)
    with pytest.raises(ValueError, match='may go on for 80 s'):
        book.reads('default', 'run:b', T0 + 280, T0 + 100, comes=True)
    book.reads('default', 'run:b', T0 + 400, T0 + 180, comes=True)
    assert book.reader('default') == 'run:b'
    book.close()


def test_a_file_of_another_version_is_not_guessed_at(tmp_path):
    path = str(tmp_path / 'triggers.sqlite')
    other = sqlite3.connect(path)
    other.execute('CREATE TABLE triggers (id INTEGER)')
    other.close()
    with pytest.raises(ValueError, match='another version'):
        TriggerBook(path)


def test_one_input_is_dealt_with_in_a_few_milliseconds(book):
    """The widest condition there is over the most events that are kept."""
    import time
    _add(book, when={'count': {'any': [SIGNAL, {'signal': 'orb'}]}, 'times': 50, 'within': '1d', 'same_symbol': False}, repeat=True)
    _add(book, 'pairs', when={'then': [{'all': [SIGNAL, {'signal': 'orb*'}], 'within': '1d'}, FILLED], 'within': '2d'}, repeat=True)
    with book._whole():
        for number in range(books.MAX_KEPT - 100):
            for trigger in book.active():
                trigger.happened.append(books.Occurrence(10_000 + number, T0 + number, (0,), 1, 'AAPL', number % 25 != 0))
    began = time.perf_counter()
    for number in range(20):
        _signal(book, T0 + 5000 + number)
    assert (time.perf_counter() - began) / 20 < 0.05


# ── the third review (2026-12-23) ────────────────────────────────────────────

def test_a_runner_that_was_replaced_never_comes_back(book):
    """Its hold had run out, another one took the call, finished it and left: then the first said that it was still there, and was believed."""
    _add(book, when_busy='latest')
    _signal(book, T0)
    book.reads('default', 'run:a', T0 + 180, T0, comes=True)
    book.take('default', T0, by='run:a'), book.begin('default', 1, 'run:a', T0)
    book.reads('default', 'run:a', T0 + 400, T0 + 200, comes=False)                       # late, and nobody had come: it is still the one
    book.reads('default', 'run:b', T0 + 600, T0 + 500, comes=True)
    book.done('default', 1, 'closed by b', T0 + 510)
    book.reads('default', 'run:b', T0 + 510, T0 + 510, comes=False)
    with pytest.raises(ValueError, match='another reader has taken'):
        book.reads('default', 'run:a', T0 + 700, T0 + 520, comes=False)
    book.done('default', 1, 'bought 10', T0 + 530)
    assert book.calls('default')[0]['outcome'] == 'closed by b'                            # what came of it was said, and stands


def test_nothing_is_known_of_a_price_that_never_came(book):
    """after a signal unless the price goes above 10 within 5 s: no price at all, and it fired at 6."""
    _add(book, when={'after': SIGNAL, 'unless': {'price': 'F', 'above': 10}, 'within': 5}, listings={'1': {'conId': 1}}, repeat=True)
    _signal(book, T0)
    assert book.tick(T0 + 50, T0 + 50) == []
    book.level(T0 + 51, 1, 'price', 9.0, {'kind': 'price', 'symbol': 'AAPL'})
    _signal(book, T0 + 52)
    assert book.tick(T0 + 99, T0 + 99) == ['t']


def test_an_absence_due_just_before_the_end_is_waited_for_and_not_for_ever(book):
    absent = {'after': {'price': 'F', 'above': 10}, 'unless': {'price': 'F', 'below': 5}, 'within': 5}
    for name in ('told', 'blind'):
        _add(book, name, when=absent, listings={'0': {'conId': 5}, '1': {'conId': 5}}, expires_s=7)
    _price(book, T0, 9.0), _price(book, T0 + 1, 11.0)
    assert book.tick(T0 + 7, {'price': T0 + 7}) == [] and len(book.active()) == 2           # known up to 5, due at 6
    assert book.tick(T0 + 9, {'price': T0 + 9}) == ['told', 'blind']
    _add(book, 'later', when=absent, listings={'0': {'conId': 5}, '1': {'conId': 5}}, expires_s=7, now=T0 + 10)
    _price(book, T0 + 11, 9.0), _price(book, T0 + 12, 11.0)
    book.tick(T0 + 100)
    assert len(book.active()) == 1
    book.tick(T0 + 17 + books.LATE_S)
    assert book.listed(None, True)[0]['state'] == 'expired'


def test_what_was_decided_stands_after_a_restart_too(tmp_path):
    """A row from long ago that turned up late counted as from the moment all had been read, or as from long ago: it depended on a restart in between."""
    fired = []
    for restarts in (False, True):
        path = str(tmp_path / f'{restarts}.sqlite')
        book = TriggerBook(path)
        _add(book, when={'then': [SIGNAL, FILLED], 'within': 30})
        book.tick(T0 + 100, T0 + 100)
        _fill(book, T0 + 110)
        if restarts:
            book.close()
            book = TriggerBook(path)
        fired.append(_signal(book, T0 + 1, now=T0 + 200))
        book.close()
    assert fired[0] == fired[1]


def test_latest_goes_by_when_it_happened_and_not_by_when_it_was_read(book):
    _add(book, repeat=True, when_busy='latest')
    book.tick(T0 + 100, T0 + 100)
    _signal(book, T0 + 30, 'NEW', now=T0 + 101), _signal(book, T0 + 1, 'OLD', now=T0 + 101)
    assert _symbols(book.take('default', T0 + 102)[0]) == ['NEW']


def test_a_move_while_a_trigger_rests_stands_in_the_way(book):
    """any(a BUY unless the price moves 10% within 10 s, a SELL) resting for 5 s: the move came while it rested."""
    _add(book, when={'any': [{'after': {'signal': 'any', 'action': 'BUY'}, 'unless': {'price': 'F', 'moves_pct': 10}, 'within': 10}, {'signal': 'any', 'action': 'SELL'}]},
         listings={'1': {'conId': 1}}, repeat=True, cooldown_s=5)
    book.level(T0, 1, 'price', 100.0, {'kind': 'price', 'symbol': 'AAPL'})
    _signal(book, T0 + 1), _signal(book, T0 + 2, action='SELL')
    book.level(T0 + 3, 1, 'price', 120.0, {'kind': 'price', 'symbol': 'AAPL'}), book.level(T0 + 5, 1, 'price', 100.0, {'kind': 'price', 'symbol': 'AAPL'})
    assert book.tick(T0 + 50, T0 + 50) == ['t'] and book.active()[0].fired == 1


def test_a_call_counts_when_it_was_begun(book):
    """Given at 3 and begun a day later: the day and the gap counted from the 3."""
    book.limits('default', 1, 30)
    _add(book, repeat=True, when_busy='queue')
    _signal(book, T0), _signal(book, T0 + 1)
    book.take('default', T0 + 3, by='run:a'), book.begin('default', 1, 'run:a', T0 + 86_404)
    book.done('default', 1, now=T0 + 86_404)
    assert '29 s away' in book.take('default', T0 + 86_405, by='run:a')[1] and '1 calls in 24 hours' in book.take('default', T0 + 86_500, by='run:a')[1]


def test_a_loss_that_nobody_was_told_of_is_never_forgotten(book):
    _add(book)
    _signal(book, T0)
    for day in (91, 182, 400):
        book.tick(T0 + day * 86_400, T0 + day * 86_400)
    assert book.take('default', T0 + 401 * 86_400)[0]['dropped'] == [{'trigger': 't', 'signals': 1}]


def test_a_file_whose_making_was_cut_off_is_made_again(tmp_path, monkeypatch):
    """After the first table it was "of another version", and had to be moved away by hand."""
    path = str(tmp_path / 'triggers.sqlite')
    with monkeypatch.context() as broken:
        broken.setattr(books, '_SCHEMA', books._SCHEMA.replace('CREATE TABLE IF NOT EXISTS agents', 'CREATE NONSENSE'))
        with pytest.raises(sqlite3.OperationalError):
            TriggerBook(path)
    book = TriggerBook(path)
    _add(book)
    book.close()


def test_rows_that_the_log_says_are_missing_are_losses(book):
    _add(book, 'signals', when_busy='drop'), _add(book, 'orders', when=FILLED), _add(book, 'later', since={'signal': 9})
    book.lose('signal', 4, 8, T0)
    assert [(each.name, each.dropped) for each in book.active()] == [('signals', 4), ('orders', 0), ('later', 0)] and book.place('signal') == 8


def test_ten_dense_triggers_are_dealt_with_at_once(book):
    """Ten triggers of many leaves, each with all it keeps unspent and one part missing: 581 ms for a signal."""
    import time
    for number in range(10):
        _add(book, f't{number}', when={'all': [*[{'signal': 'orb'}] * (len('0123456789') + 1), FILLED], 'within': '1d'}, repeat=True)
    for trigger in book.active():
        trigger.happened = [books.Occurrence(10_000 + number, T0 + number, tuple(range(11)), 1, 'AAPL') for number in range(books.MAX_KEPT)]
        trigger.looked = trigger.happened[-1].moment
    began = time.perf_counter()
    for number in range(5):
        _signal(book, T0 + 5000 + number)
    assert (time.perf_counter() - began) / 5 < 0.08


# ── what nobody could see (the fourth review) ────────────────────────────────

ABSENT = {'after': SIGNAL, 'unless': {'price': 'F', 'above': 10}, 'within': 5, 'same_symbol': False}


def _said(book, now):
    """What the signals of the next call say is not known: ``(of, from, to)`` in seconds after ``T0``."""
    call, _why = book.take('default', now)
    book.done('default', call['call'])
    return [(each['of'], each['from_at'] - T0, each['to_at'] - T0) for signal in call['signals'] for found in signal['found'] for each in found.get('not_known', [])]


def test_that_a_price_did_not_get_there_is_not_claimed_for_the_time_before_its_first(book):
    """The first price ever came 45 s after the five seconds were over, and it was said that it had not gone above 10."""
    _add(book, when=ABSENT, listings={'1': {'conId': 5}}, repeat=True)
    _signal(book, T0 + 1)
    assert book.tick(T0 + 50, T0 + 50) == []
    _price(book, T0 + 51, 9.0)
    assert book.tick(T0 + 60, T0 + 60) == ['t'] and _said(book, T0 + 70) == [('F', 1, 6)]
    _signal(book, T0 + 80)
    assert book.tick(T0 + 90, T0 + 90) == ['t'] and _said(book, T0 + 95) == []


@pytest.mark.parametrize('heard, says', [((105, 112), []), ((140,), [('F', 101, 106)]), ((105, 140), [('F', 103, 106)])])
def test_nor_for_the_time_that_ib_was_away(book, heard, says):
    """trader_service heard nothing for half a minute, and what a price did meanwhile was said not to have happened."""
    _add(book, when=ABSENT, listings={'1': {'conId': 5}}, repeat=True)
    _price(book, T0, 9.0)
    for second in range(0, 101, 5):
        book.tick(T0 + second, T0 + second)
    _signal(book, T0 + 101)
    fired = [book.tick(T0 + second, {'signal': T0 + second, 'price': T0 + second}) for second in heard]
    assert fired[-1] == ['t'] and _said(book, T0 + 150) == says


def test_nor_for_signals_that_the_log_lost(tmp_path):
    """And a restart in between does not forget it."""
    book = TriggerBook(str(tmp_path / 'triggers.sqlite'))
    _add(book, when={'after': {'order': 'cancelled'}, 'unless': {'signal': 'orb_*'}, 'within': 10}, repeat=True)
    book.tick(T0 + 5, T0 + 5)
    book.event(T0 + 6, T0 + 6, 1, {'kind': 'cancelled', 'symbol': 'AAPL'})
    book.lose('signal', 3, 1, T0 + 12)
    book.close()
    book = TriggerBook(str(tmp_path / 'triggers.sqlite'))
    assert book.tick(T0 + 30, T0 + 30) == ['t'] and _said(book, T0 + 40) == [('orb_*', 6, 12)]
    book.close()


def test_two_levels_of_one_step_are_two_things_in_their_order(book):
    """9 to 11 at once is above 10 and THEN above 11: as one event it was neither, and nothing said so."""
    def levels(*prices):
        return {'then': [{'price': 'F', how: level} for how, level in prices], 'within': 30}
    both = {'0': {'conId': 5}, '1': {'conId': 5}}
    for name, *prices in (('up', ('above', 10), ('above', 11)), ('wrong', ('above', 11), ('above', 10)), ('down', ('below', 10), ('below', 9.5))):
        _add(book, name, when=levels(*prices), listings=both)
    _add(book, 'move', when={'then': [{'price': 'F', 'moves_pct': 10}, {'price': 'F', 'above': 11}], 'within': 30}, listings=both)
    assert _price(book, T0, 9.0) == [] and _price(book, T0 + 1, 11.0) == ['up', 'move']                # 9.9, 10, 11
    assert _price(book, T0 + 2, 9.0) == ['down'] and [each.name for each in book.active()] == ['wrong']


@pytest.mark.parametrize('more, says', [({'ask': 'x' * 4001}, '4001 characters'), ({'note': 'x' * 4001}, 'say it shorter'), ({'attach': ['orders'] * 11}, 'at most 10'), ({'attach': ['x' * 301]}, '300')])
def test_an_instruction_is_kept_whole_or_not_at_all(book, more, says):
    """`Only BUY if the second close confirms` was kept as `Only BUY`."""
    with pytest.raises(ValueError, match=says):
        _add(book, **more)
    assert _add(book, ask='x' * 4000).spec['ask'] == 'x' * 4000


def test_a_call_holds_what_a_model_can_read_and_the_rest_is_the_next_one(book):
    """2,000 signals of one minute were one prompt of a megabyte."""
    _add(book, repeat=True, when_busy='batch:60:100'), _add(book, 'urgent', repeat=True, when_busy='batch:60:100', priority=5, when={'signal': 'x'})
    for number in range(400):
        _signal(book, T0 + number / 10, symbol=f'S{number}')
    for number in range(3):
        _signal(book, T0 + 41, strategy='x', symbol=f'X{number}')
    calls, now = [], T0 + 200
    while (call := book.take('default', now)[0]) is not None:
        book.done('default', call['call'])
        calls.append(call)
    shown = [[len(signal['found']) for signal in call['signals']] for call in calls]
    assert all(sum(each) <= books.MAX_EVENTS for each in shown) and calls[0]['signals'][0]['trigger'] == 'urgent' and calls[0]['signals'][0]['not_shown'] == 0
    assert sum(signal['merged'] for call in calls for signal in call['signals'] if signal['trigger'] == 't') == 403
    assert all(signal['not_shown'] == signal['merged'] - len(signal['found']) for call in calls for signal in call['signals'])


def test_a_row_that_came_late_counts_as_from_one_moment_whatever_the_restarts(tmp_path):
    """What was known was written down every ten seconds: a restart just after a late row judged it by an older moment."""
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    _add(book, repeat=True)
    book.tick(T0 + 100, T0 + 100), book.tick(T0 + 108, T0 + 108)
    _signal(book, T0 + 50, now=T0 + 109)
    book.close()
    again = TriggerBook(path)
    assert again.known['signal'] == T0 + 106
    again.close()


def test_a_trigger_that_a_later_release_does_not_understand_ends_alone(tmp_path):
    """One stored condition that the parser had begun to refuse, and the service did not start for anybody."""
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    _add(book, 'old'), _add(book, 'good'), _add(book, 'other', agent='else')
    book.db.execute("UPDATE triggers SET spec = replace(spec, '\"signal\": \"any\"', '\"signal\": \"any\", \"mood\": 1') WHERE name = 'old'")
    book.close()
    book = TriggerBook(path)
    assert [each.name for each in book.active()] == ['good', 'other'] and _signal(book, T0 + 1) == ['good', 'other']
    told = book.expired_lately('default', T0)
    assert [each['trigger'] for each in told] == ['old'] and 'add it again' in told[0]['why']
    assert {each['name']: each['state'] for each in book.listed(None, True)}['old'] == 'not understood'
    book.close()


# ── a time, a silence, and what has to be so ─────────────────────────────────

NOON = dt.datetime(2026, 12, 24, 17, 20, tzinfo=dt.timezone.utc).timestamp()             # 12:20 in New York, which closes at 13:00 that day


def _events(book, now, agent='default'):
    call, _why = book.take(agent, now)
    book.done(agent, call['call'], now=now)
    return [event for signal in call['signals'] for found in signal['found'] for event in found['events']]


def test_a_time_comes_on_every_trading_day(book):
    _add(book, when={'time': 'close-10m NYSE'}, now=NOON, repeat=True, expires_s=10 * 86400)
    assert book.tick(NOON + 1799, NOON + 1799) == [] and book.tick(NOON + 1800.5, NOON + 1800) == ['t']
    event = _events(book, NOON + 1810)[0]
    assert (event['kind'], event['at'], event['says'], 'missed' in event) == ('time', NOON + 1800, 'NYSE is open from 09:30 to 13:00 on Thu 24 Dec (America/New_York)', False)
    monday = NOON + 4 * 86400 + 3 * 3600 + 1800
    assert book.tick(monday - 1, monday - 1) == [] and book.tick(monday, monday) == ['t']


def test_a_time_that_came_while_the_service_was_away_is_told_when_it_is_back(tmp_path):
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    _add(book, when={'time': 'every 10m'}, repeat=True, expires_s=86400)
    book.close()
    book = TriggerBook(path)
    assert book.tick(T0 + 3000, T0 + 3000) == ['t']
    call = book.take('default', T0 + 3010)[0]
    book.done('default', call['call'])
    assert [(signal['merged'], signal['found'][0]['events'][0]['at']) for signal in call['signals']] == [(5, T0 + 3000)]                      # the newest of a time is told, and how many they were
    assert book.tick(T0 + 3599, T0 + 3599) == [] and book.tick(T0 + 3600, T0 + 3600) == ['t']
    book.close()


@pytest.mark.parametrize('when, says', [({'time': '2001-01-01T00:00Z'}, 'is over'), ({'time': 'every 2h'}, 'expires before it is every 2h')])
def test_a_time_that_never_comes_is_refused(book, when, says):
    with pytest.raises(ValueError, match=says):
        _add(book, when=when, now=NOON)
    assert book.active() == [] and book.listed(None, True) == [] and _add(book, when={'any': [when, SIGNAL]} if says != 'is over' else SIGNAL, now=NOON)


def test_nothing_for_an_hour_is_told_every_hour_that_nothing_comes(book):
    _add(book, when={'no': {'any': [SIGNAL, FILLED]}, 'for': '1h'}, repeat=True, expires_s=86400)
    assert book.tick(T0 + 3000, T0 + 3000) == []
    _signal(book, T0 + 3500)
    assert book.tick(T0 + 7090, T0 + 7090) == [] and book.tick(T0 + 7103, T0 + 7103) == ['t']                    # an hour from the signal
    assert _events(book, T0 + 7200) == [{'kind': 'start', 'at': T0 + 3500, 'since': 'it came', 'of': 'signal * or order filled'}]
    assert book.tick(T0 + 10_690, T0 + 10_690) == [] and book.tick(T0 + 10_703, T0 + 10_703) == ['t'] and _events(book, T0 + 10_800) == [{'kind': 'start', 'at': T0 + 7100, 'since': 'it was told', 'of': 'signal * or order filled'}]


def test_a_silence_is_counted_while_the_trigger_rests(book):
    """What came during the rest began nothing, and nothing began it anew: it was never told again."""
    _add(book, when={'no': SIGNAL, 'for': 10}, repeat=True, cooldown_s=30, expires_s=86400)
    assert book.tick(T0 + 13, T0 + 13) == ['t']
    _signal(book, T0 + 20)
    assert [second for second in range(21, 80) if book.tick(T0 + second, T0 + second)] == [42, 72]              # every ten seconds it is so, and every thirty it is told


def test_one_order_that_is_not_filled(book):
    """An LLM that has just placed it could not say: tell me in ten minutes if #1934 is still not filled."""
    def fill(at, number):
        return book.event(at, at, 5, {'kind': 'filled', 'symbol': 'F', 'order_id': number})
    for name in ('this', 'filled'):
        _add(book, name, when={'no': {'order': 'filled', 'order_id': 1934 if name == 'this' else 7}, 'for': '10m'})
    fill(T0 + 100, 7), fill(T0 + 101, 8), book.tick(T0 + 110, T0 + 110)
    assert [each.name for each in book.active()] == ['this']                         # what was filled is not filled again: nothing is waited for, and nothing told 10 minutes after it
    assert book.listed(None, True)[-1]['state'] == 'over: it came' and book.tick(T0 + 602.5, T0 + 602.5) == ['this']


WHILE = {'on': SIGNAL, 'while': {'price': 'SPY', 'below': 730}}


def test_what_has_to_be_so_when_it_happens(book):
    """`EURUSD above 1.08 while SPY is under 730` was registered as two things that happen within an hour."""
    _add(book, when=WHILE, listings={'1': {'conId': 9}}, repeat=True)
    assert _price(book, T0 + 1, 734.0, 9) == [] and _signal(book, T0 + 2) == []
    assert _price(book, T0 + 3, 729.0, 9) == [] and _price(book, T0 + 4, 728.0, 9) == [] and _signal(book, T0 + 5) == ['t']           # to get there is not what is asked
    assert _events(book, T0 + 20)[0]['while'] == [{'kind': 'price', 'of': 'F', 'price': 728.0, 'quoted_in': 'not known', 'at': T0 + 4}]
    assert _price(book, T0 + 30, 731.0, 9) == [] and _signal(book, T0 + 31) == []


def test_what_has_to_be_so_is_known_after_a_restart(tmp_path):
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    _add(book, when=WHILE, listings={'1': {'conId': 9}}, repeat=True)
    _price(book, T0 + 1, 729.0, 9)
    book.close()
    book = TriggerBook(path)
    assert _signal(book, T0 + 5) == ['t']
    book.close()


def test_what_nobody_knows_is_so_or_not_is_told_with_it(book):
    _add(book, when=WHILE, listings={'1': {'conId': 9}}, repeat=True)
    assert _signal(book, T0 + 1) == ['t']
    call, _why = book.take('default', T0 + 9)
    assert call['signals'][0]['found'][0]['not_known'] == [{'leaf': 'state', 'of': 'SPY below 730', 'from_at': T0 + 1, 'to_at': T0 + 1}]


def test_a_holding_that_is_gone_loses_nothing_any_more(book):
    _add(book, when={'on': SIGNAL, 'while': {'position': 'any', 'loses_pct': 3}}, repeat=True)
    book.tick(T0 + 5, T0 + 5)
    assert _signal(book, T0 + 6) == []                                                                           # the holdings were read, and there are none
    book.level(T0 + 7, 5, 'position', -4.0, {'kind': 'position', 'symbol': 'F'}), book.level(T0 + 7, 6, 'position', 1.0, {'kind': 'position', 'symbol': 'GM'})
    assert _signal(book, T0 + 8) == ['t'] and _events(book, T0 + 20)[0]['while'] == [{'kind': 'position', 'of': 'F', 'day_pct': -4.0, 'at': T0 + 7}]                 # which one, and not `any`
    book.held({6}, T0 + 8.5)
    assert _signal(book, T0 + 9) == [] and _signal(book, T0 + 8.2, now=T0 + 9.5) == ['t']                        # it was there then


def test_a_move_is_put_in_order_by_where_the_price_stood_and_not_by_where_it_counts_from(book):
    """3% counts from 103 and 5% still from 100: from 103 to 110 the price passed 105 before 106.09."""
    both = {'0': {'conId': 5}, '1': {'conId': 5}}
    for name, first, then in (('right', 5, 3), ('wrong', 3, 5)):
        _add(book, name, when={'then': [{'price': 'F', 'moves_pct': first}, {'price': 'F', 'moves_pct': then}], 'within': 5}, listings=both)
    assert [_price(book, T0 + second, price) for second, price in ((1, 100.0), (2, 103.0), (20, 110.0))] == [[], [], ['right']]


def test_a_loss_has_the_rights_of_who_asked(book):
    """The last call of an agent said only that a signal had been dropped, and was made with every right there is."""
    _add(book, when_busy='drop', role='proposer', only_reduces=True, repeat=True, expires_s=100)
    _signal(book, T0 + 1)
    call = book.take('default', T0 + 1)[0]
    _signal(book, T0 + 2)
    book.done('default', call['call'], now=T0 + 3), book.tick(T0 + 200, T0 + 200)
    last = book.take('default', T0 + 201)[0]
    assert last['signals'] == [] and last['dropped'] == [{'trigger': 't', 'signals': 1, 'asked_as': 'proposer', 'only_reduces': True}]


def test_a_fall_within_ten_minutes(book):
    """`SPY drops half a percent within any ten minutes`: from the start alone a slow slide of a day was one."""
    _add(book, when={'price': 'F', 'falls_pct': 1, 'within': '10m'}, listings={'0': {'conId': 5}}, repeat=True, cooldown_s=0)
    slide = [_price(book, T0 + 600 * step, 100.0 - 0.4 * step) for step in range(1, 5)]
    assert slide == [[], [], [], []]                                              # 0.4 in ten minutes, and 1.6 in all
    assert _price(book, T0 + 2500, 98.0) == [] and _price(book, T0 + 2600, 97.3) == ['t']                      # 98.4 was within the last ten
    assert _price(book, T0 + 2700, 96.8) == [] and _price(book, T0 + 2800, 96.3) == ['t']                      # the next one counts from where it was told


def test_a_fall_that_comes_while_it_rests_is_told_after_the_rest(book):
    _add(book, when={'price': 'F', 'falls_pct': 1}, listings={'0': {'conId': 5}}, repeat=True, cooldown_s=60)
    assert [_price(book, T0 + second, price) for second, price in ((1, 100.0), (2, 98.9), (3, 98.95), (30, 97.0), (61, 97.1), (63, 97.05))] == [[], ['t'], [], [], [], ['t']]


def test_the_highest_that_a_fall_counts_from_outlives_a_restart(tmp_path):
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    _add(book, when={'price': 'F', 'falls_pct': 1}, listings={'0': {'conId': 5}})
    _price(book, T0 + 1, 100.0), _price(book, T0 + 2, 110.0), book.tick(T0 + 11, T0 + 11)
    book.close()
    book = TriggerBook(path)
    assert _price(book, T0 + 20, 108.95) == [] and _price(book, T0 + 21, 108.9) == ['t']
    book.close()


def test_two_strategies_that_agree(book):
    _add(book, when={'count': {'signal': 'any', 'action': 'BUY'}, 'times': 2, 'within': '5m', 'distinct': 'strategy'})
    assert [_signal(book, T0 + second, strategy=strategy, symbol=symbol, conid=conid) for second, strategy, symbol, conid in (
        (1, 'orb', 'AAPL', 1), (2, 'orb', 'AAPL', 1), (3, 'rsi', 'F', 2), (4, 'rsi', 'AAPL', 1))] == [[], [], [], ['t']]


def test_one_order_is_not_another_of_the_same_symbol(book):
    """An order was filled in part, another of the symbol whole: the first was taken for done."""
    _add(book, when={'after': {'order': 'partly_filled'}, 'unless': {'order': 'filled'}, 'within': '5m', 'same_order': True})
    for second, kind, number in ((1, 'partly_filled', 7), (20, 'filled', 8)):
        book.event(T0 + second, T0 + second, 5, {'kind': kind, 'symbol': 'F', 'order_id': number})
    assert book.tick(T0 + 304, T0 + 304) == ['t']


def test_what_became_of_an_order_is_told_with_the_last_silence_about_it(tmp_path):
    """`stuck` of order 5101 went on every minute after it had been cancelled (paper, 2026-12-23). What became of it the service reads in the journal, and
    the book asks when it tells: with a rest between two notices as well, and with an `any` of silences when the last of them is over."""
    from trader.triggers.cli import in_words
    fate = {'order_id': 5101, 'action': 'BUY', 'symbol': 'F', 'was': 'cancelled', 'at': T0 + 80}
    one, two = ({'no': {'order': 'filled', 'order_id': number}, 'for': '1m'} for number in (5101, 5102))
    for when, cooldown in ((one, None), (one, 3000), ({'any': [one, two]}, None), ({'any': [one, {'any': [two, two]}]}, 3000)):
        book = TriggerBook(str(tmp_path / f'{len(str(when))}{cooldown}.sqlite'))
        over = set()
        book.fate = lambda _trigger, leaves, _at: [fate for leaf in leaves if leaf.order_id in over]
        _add(book, when=when, repeat=True, cooldown_s=cooldown)
        assert book.tick(T0 + 70, T0 + 70) == ['t']
        book.done('default', book.take('default', T0 + 73)[0]['call'])
        over.update({5101} if len(str(when)) < 80 else {5101, 5102})
        assert book.tick(T0 + 130, T0 + 130) == ['t'] and book.active() == [] and book.tick(T0 + 300, T0 + 300) == []
        found = book.take('default', T0 + 301)[0]['signals'][0]['found']
        event = found[-1]['events'][0]
        assert event['fate'] == [fate] and '; order 5101 (BUY F) was cancelled at ' in in_words(event) and in_words(event).endswith(': nothing more comes of it')
        assert [each['state'] for each in book.listed(None, True)] == ['over: it cannot come any more']
        book.close()


def test_an_any_of_two_silences_goes_on_with_the_one_that_is_left(book):
    _add(book, when={'any': [{'no': {'order': 'filled', 'order_id': number}, 'for': '1m'} for number in (1, 2)]}, repeat=True)
    book.fate = lambda _trigger, leaves, _at: [{'order_id': 1, 'action': 'BUY', 'symbol': 'F', 'was': 'cancelled', 'at': T0}] if leaves[0].order_id == 1 else []
    assert book.tick(T0 + 70, T0 + 70) == ['t'] and len(book.active()) == 1 and book.tick(T0 + 130, T0 + 130) == ['t'] and len(book.active()) == 1
    assert [silence.start for silence in book.active()[0].silences if any(silence.start in each.leaves for each in book.active()[0].happened)] == [book.active()[0].silences[1].start]


# ── the sixth review ─────────────────────────────────────────────────────────

def test_a_moment_is_told_once_whatever_becomes_of_its_calendar(book, monkeypatch):
    """`Close everything`, ten minutes before the end: four times, while the hours of the next day could not be read."""
    _add(book, when={'time': 'close-10m NYSE'}, now=NOON, repeat=True, expires_s=10 * 86400)
    real, asked = books.clock.next_after, []
    monkeypatch.setattr(books.clock, 'next_after', lambda *_: asked.append(1) or (_ for _ in ()).throw(ValueError('could not be read')))
    assert [book.tick(NOON + 1801 + second, NOON) for second in range(30)] == [['t'], *[[]] * 29] and len(asked) == 1
    monkeypatch.setattr(books.clock, 'next_after', real)
    assert book.tick(NOON + 1900, NOON) == [] and book.active()[0].watched['next:0'] == NOON + 4 * 86400 + 3 * 3600 + 1800          # asked again a minute later: Monday
    assert book.active()[0].fired == 1


@pytest.mark.parametrize('prices, fires', [(((101, 731.0), (103, 729.0)), []), (((101, 729.0), (103, 731.0)), ['t'])])
def test_what_is_so_is_judged_when_it_happened_and_not_when_it_was_read(book, prices, fires):
    """A signal of 102 was read at 104, after the price of 103."""
    _add(book, when=WHILE, listings={'1': {'conId': 9}}, repeat=True)
    for second, price in prices:
        _price(book, T0 + second, price, 9)
    assert _signal(book, T0 + 102, now=T0 + 104) == fires


def test_nobody_knows_what_was_so_while_nobody_could_look(tmp_path):
    book = TriggerBook(str(tmp_path / 'triggers.sqlite'))
    _add(book, when=WHILE, listings={'1': {'conId': 9}}, repeat=True, expires_s=86400)
    _price(book, T0 + 1, 731.0, 9), book.tick(T0 + 10, T0 + 10)
    book.away.add('price')
    assert _signal(book, T0 + 20) == ['t'] and _said(book, T0 + 30) == [('SPY below 730', 20, 20)]                 # it goes on
    book.missed('price', T0 + 60), book.away.clear()
    assert _signal(book, T0 + 40, now=T0 + 61) == ['t'] and _said(book, T0 + 70) == [('SPY below 730', 40, 40)]
    assert _signal(book, T0 + 71) == ['t'] and _said(book, T0 + 75) == [('SPY below 730', 71, 71)]                 # what was seen before it says nothing after it
    assert _price(book, T0 + 76, 731.0, 9) == [] and _signal(book, T0 + 77) == []                                    # and is over
    book.close()
    book = TriggerBook(str(tmp_path / 'triggers.sqlite'))
    # A new process has seen no price yet: what the last one saw is from before nobody listened.
    assert _signal(book, T0 + 82) == ['t'] and _said(book, T0 + 90) == [('SPY below 730', 82, 82)]
    assert _price(book, T0 + 91, 731.0, 9) == [] and _signal(book, T0 + 92) == []
    book.close()


@pytest.mark.parametrize('when, fires', [({'then': [SIGNAL, {'time': 'every 1m'}], 'within': '20s'}, True), ({'after': SIGNAL, 'unless': {'time': 'every 1m'}, 'within': '20s'}, False)])
def test_every_moment_that_came_meanwhile_takes_part(tmp_path, when, fires):
    """Only the first of those that came while the service was away did: a signal at 210 was followed by no minute until 230."""
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    _add(book, when=when)
    book.close()
    book = TriggerBook(path)
    book.tick(T0 + 235)
    _signal(book, T0 + 110, now=T0 + 235)
    book.tick(T0 + 240, T0 + 240)
    assert (book.active() == []) is fires
    book.close()


def test_a_clock_does_not_go_on_after_its_trigger(tmp_path):
    """190 seconds of a trigger, and an hour later it told of 59 minutes."""
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    _add(book, when={'time': 'every 1m'}, repeat=True, expires_s=190)
    book.close()
    book = TriggerBook(path)
    book.tick(T0 + 3600, T0 + 3600)
    assert _taken(book, T0 + 3600) == [('t', 3)] and book.active() == []
    book.close()


def test_a_week_of_minutes_is_dealt_with_in_steps_and_all_of_it(book):
    _add(book, when={'time': 'every 1m'}, repeat=True, expires_s=7 * 86400)
    steps = 0
    while book.active():
        steps += bool(book.tick(T0 + 8 * 86400, T0 + 8 * 86400))
    assert steps == 7 * 1440 // books.AT_ONCE + 1 and _taken(book, T0 + 9 * 86400) == [('t', 7 * 1440 - 1)]


def test_silences_that_were_not_looked_at_are_all_told(tmp_path):
    """Five of ten minutes in fifty-five: after an hour away there were two, and nothing said that three were missing."""
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    _add(book, when={'no': SIGNAL, 'for': '10m'}, repeat=True, when_busy='queue', expires_s=3300)
    book.close()
    book = TriggerBook(path)
    book.tick(T0 + 3603, T0 + 3603)
    assert book.active() == [] and book.waiting('default') == 5
    book.close()


def test_a_silence_of_a_day_leaves_nothing_behind(book):
    """A thousand silences of a minute were a thousand and one rows, and each was looked at every second."""
    _add(book, when={'no': SIGNAL, 'for': '1m'}, repeat=True, when_busy='latest', expires_s=86400)
    for minute in range(1, 400):
        book.tick(T0 + 60 * minute + 3, T0 + 60 * minute + 3)
        if minute % 7 == 0:
            _signal(book, T0 + 60 * minute + 5)
    assert len(book.active()[0].happened) < 5 and book.db.execute('SELECT COUNT(*) FROM happened').fetchone()[0] < 5 and book.active()[0].fired > 300


def test_two_silences_are_counted_apart(book):
    """They had one start, and the shorter one used it up."""
    a, b = {'signal': 'a'}, {'signal': 'b'}
    _add(book, 'both', when={'any': [{'no': a, 'for': 10}, {'no': b, 'for': 25}]}, repeat=True, when_busy='queue')
    _add(book, 'same', when={'any': [a, {'no': a, 'for': 10}]}, repeat=True, when_busy='queue')
    for second in range(1, 30):
        if second == 3:
            _signal(book, T0 + second, strategy='a')
        book.tick(T0 + second, T0 + second)
    assert {each.name: each.fired for each in book.active()} == {'both': 3, 'same': 3}                     # 13, 23 and 25; the signal, 13 and 23


def test_a_time_that_nothing_follows_is_followed_by_nothing_of_anything(book):
    """10 s without a fill, from the close on: a fill of one share before it made a fill of another after it count for nothing."""
    _add(book, when={'after': {'time': 'every 1m'}, 'unless': FILLED, 'within': 10}, repeat=True)
    _fill(book, T0 + 57, 'A', 1), book.tick(T0 + 60.5, T0 + 60.5), _fill(book, T0 + 68, 'B', 2)
    assert book.tick(T0 + 75, T0 + 75) == [] and book.tick(T0 + 121, T0 + 121) == [] and book.tick(T0 + 133, T0 + 133) == ['t']


def test_where_the_price_stood_outlives_a_restart(tmp_path):
    path = str(tmp_path / 'triggers.sqlite')
    book, both = TriggerBook(path), {'0': {'conId': 5}, '1': {'conId': 5}}
    for name, first, then in (('right', 5, 3), ('wrong', 3, 5)):
        _add(book, name, when={'then': [{'price': 'F', 'moves_pct': first}, {'price': 'F', 'moves_pct': then}], 'within': 5}, listings=both)
    _price(book, T0 + 1, 100.0), _price(book, T0 + 2, 103.0)
    book.close()
    book = TriggerBook(path)
    assert _price(book, T0 + 20, 110.0) == ['right']
    book.close()


def test_what_happened_before_a_trigger_was_set_counts_as_from_then(book):
    """An old fill, heard of now, began a silence that was over before the trigger was there."""
    _add(book, when={'no': FILLED, 'for': 60}, now=T0)
    _fill(book, T0 - 160, now=T0 + 5)
    assert book.tick(T0 + 61, T0 + 61) == [] and book.tick(T0 + 63, T0 + 63) == ['t'] and _events(book, T0 + 70)[0]['at'] == T0


def test_a_price_from_before_is_where_it_starts_and_nothing_that_happened(book):
    """Prices that waited when the trigger was set, for another one."""
    _add(book, when={'price': 'F', 'above': 10}, listings={'0': {'conId': 5}})
    assert [_price(book, T0 + second, price) for second, price in ((-3, 9.0), (-2, 11.0), (1, 9.5), (2, 10.5))] == [[], [], [], ['t']]


# ── what the seventh review saw ──────────────────────────────────────────────

TRAIL = {'price': 'F', 'falls_pct': 2}


def test_the_highest_price_outlives_a_trigger_that_was_refused(book):
    """100, 110, and another trigger that is refused: then 107 was no fall any more."""
    _add(book, when=TRAIL)
    _price(book, T0 + 1, 100.0), _price(book, T0 + 2, 110.0)
    with pytest.raises(ValueError, match='expires before'):
        _add(book, 'other', when={'time': 'every 1h'}, expires_s=1800, now=T0 + 3)
    assert _price(book, T0 + 4, 107.0) == ['t']


@pytest.mark.parametrize('when', [TRAIL, {**TRAIL, 'within': '10m'}])
def test_a_fall_that_could_not_be_written_down_is_one_when_it_is_read_again(book, when):
    _add(book, when=when)
    _add(book, 'untouched', when={'price': 'GM', 'falls_pct': 2}, listings={'0': {'conId': 6}})
    book.active()[0].spec['listings'] = {'0': {'conId': 5}}
    _price(book, T0 + 1, 100.0), _price(book, T0 + 2, 110.0), _price(book, T0 + 2, 50.0, 6)
    book.db.execute("CREATE TRIGGER full BEFORE INSERT ON inbox BEGIN SELECT RAISE(ABORT, 'disk is full'); END")
    for _ in range(2):
        with pytest.raises(sqlite3.Error, match='disk is full'):
            _price(book, T0 + 3, 107.0)
    book.db.execute('DROP TRIGGER full')
    assert book.active()[1].watched['0'] == 50.0
    book.active()[0].spec['listings'] = {'0': {'conId': 5}}
    assert _price(book, T0 + 3, 107.0) == ['t']


def test_a_moment_is_one_thing_that_happened_however_many_ask_for_it(book):
    """`every 1m, then every 1m` fired at the first minute, with two copies of it."""
    _add(book, when={'then': [{'time': 'every 1m'}, {'time': 'every 1m'}], 'within': '5m'})
    _add(book, 'either', agent='me', when={'any': [{'time': 'every 1m'}, {'time': 'every 2m'}]}, repeat=True, when_busy='queue')
    assert [book.tick(T0 + second, T0 + second) for second in (61, 121)] == [['either'], ['t', 'either']]
    assert [event['at'] - T0 for event in _events(book, T0 + 122)] == [60, 120]
    assert [[event['time'] for event in _events(book, T0 + 123, 'me')] for _ in range(2)] == [['every 1m'], ['every 1m and every 2m']]
    assert _taken(book, T0 + 125, 'me') is None


def test_a_silence_goes_on_while_much_else_happens(book):
    """319 signals of b, and that a had been silent for an hour was forgotten."""
    _add(book, when={'any': [{'no': {'signal': 'a'}, 'for': '1h'}, {'signal': 'b'}]}, repeat=True, when_busy='queue:500', expires_s=8000)
    for number in range(books.MAX_KEPT + 19):
        _signal(book, T0 + number, strategy='b')
    assert book.tick(T0 + 3610, T0 + 3610) == ['t'] and book.tick(T0 + 7210, T0 + 7210) == ['t']


@pytest.mark.parametrize('came, silent', [('a', 'b'), ('b', 'a')])
def test_which_of_two_was_silent(book, came, silent):
    _add(book, when={'any': [{'no': {'signal': 'a'}, 'for': 60}, {'no': {'signal': 'b'}, 'for': 60}]})
    _signal(book, T0 + 30, strategy=came)
    book.tick(T0 + 65, T0 + 65)
    assert [(event['kind'], event['of'], event['at'] - T0) for event in _events(book, T0 + 70)] == [('start', f'signal {silent}', 0)]


def test_what_did_not_follow_is_named(book):
    _add(book, when={'any': [{'after': SIGNAL, 'unless': {'order': 'filled'}, 'within': 10}, {'after': SIGNAL, 'unless': {'order': 'cancelled', 'order_id': 7}, 'within': 20}]})
    _signal(book, T0 + 1), _fill(book, T0 + 5)
    book.tick(T0 + 30, T0 + 30)
    call, _why = book.take('default', T0 + 35)
    assert call['signals'][0]['found'][0]['absent'] == [{'of': 'order cancelled #7', 'from_at': T0 + 1, 'to_at': T0 + 21}]


def test_a_state_of_a_moment_ago_is_told_without_a_number_of_now(book):
    """110 at 20, 115 at 30, 95 at 40: a signal of 35 that was read at 41 said that F was at 110 at 40."""
    _add(book, when={'on': SIGNAL, 'while': {'price': 'F', 'above': 100}}, repeat=True, listings={'1': {'conId': 5}})
    for second, price in ((20, 110.0), (30, 115.0), (40, 95.0)):
        _price(book, T0 + second, price)
    assert _signal(book, T0 + 35, now=T0 + 41) == ['t'] and _signal(book, T0 + 41) == []
    assert _events(book, T0 + 45)[0]['while'] == [{'kind': 'price', 'of': 'F', 'price': 115.0, 'quoted_in': 'not known', 'at': T0 + 30}]
    for number in range(books.LAST_ONES):
        _price(book, T0 + 45 + number / 100, 95.0)
    assert _signal(book, T0 + 36, now=T0 + 47) == ['t']      # of longer ago it is known on which side it was, and not where
    assert _events(book, T0 + 50)[0]['while'] == [{'kind': 'price', 'of': 'F', 'is': 'F above 100', 'so': True, 'since_at': T0 + 20}]
    book.level(T0 + 50, 5, 'price', 101.0, {'kind': 'price', 'symbol': 'F', 'price': 101.0, 'data': 'delayed', 'traded_at': T0 - 850})
    assert _signal(book, T0 + 51) == ['t']
    assert _events(book, T0 + 55)[0]['while'] == [{'kind': 'price', 'of': 'F', 'price': 101.0, 'quoted_in': 'not known', 'at': T0 + 50, 'data': 'delayed', 'traded_at': T0 - 850}]


def test_one_order_is_the_journals_and_not_its_number(book):
    """IB gave 17 again in another session: a part of the one and the end of the other were taken for one order."""
    _add(book, when={'then': [{'order': 'partly_filled'}, FILLED], 'within': 60, 'same_order': True})
    def order(at, kind, name, number=17):
        return book.event(at, at, 1, {'kind': kind, 'strategy': 'x', 'symbol': 'F', 'order_id': number, '_order': name})
    assert order(T0 + 1, 'partly_filled', 'one') == [] == order(T0 + 2, 'filled', 'another') and order(T0 + 3, 'filled', 'one', 18) == ['t']
    assert all('_order' not in event for event in _events(book, T0 + 6))


def test_an_order_that_ended_in_any_way_is_not_waited_for_again(book):
    _add(book, when={'no': {'order': 'any', 'order_id': 7}, 'for': 10}, repeat=True)
    assert _fill(book, T0 + 5) == [] and book.tick(T0 + 8, T0 + 8) == [] and book.active() == []


def test_leave_to_act_is_on_the_disk_before_it_is_given(book):
    """`synchronous=NORMAL` loses the last of what was written when the power fails: a call that somebody had begun was given as new."""
    _add(book)
    _signal(book, T0 + 1)
    said = []
    book.db.set_trace_callback(said.append)
    call, _why = book.take('default', T0 + 10, by='run:1')
    assert not any('FULL' in each for each in said)
    assert book.begin('default', call['call'], 'run:1', T0 + 11)
    begun = next(place for place, each in enumerate(said) if each.startswith('UPDATE calls SET begun'))
    assert max(place for place, each in enumerate(said[:begun]) if 'synchronous' in each and 'FULL' in each) >= 0 and book.db.execute('PRAGMA synchronous').fetchone()[0] == 1
    book.done('default', call['call'])
    said.clear()
    _add(book, 'u', now=T0 + 12), _signal(book, T0 + 13), book.take('default', T0 + 20)
    assert any('synchronous=FULL' in each for each in said)
    book.db.set_trace_callback(None)


# ── and the eighth ───────────────────────────────────────────────────────────

def test_a_high_outlives_a_process_that_was_killed(tmp_path):
    """It was written down every two seconds: killed in between, a stop that trails went by the one before."""
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    _add(book, when=TRAIL)
    _price(book, T0 + 1, 100.0), book.tick(T0 + 1, T0 + 1), _price(book, T0 + 1.2, 110.0), _price(book, T0 + 1.4, 109.0)
    again = TriggerBook(path)                                # and nobody closed the first
    assert _price(again, T0 + 4, 107.0) == ['t']
    again.close(), book.close()


def test_a_number_from_before_a_short_time_without_ib_says_nothing_after_it(book):
    """Seen at 9, IB away at 10 and there again at 15, a signal at 16: 760 suppressed it, and 700 was told as if it were known."""
    _add(book, when=WHILE, listings={'1': {'conId': 9}}, repeat=True)
    book.tick(T0 + 8, T0 + 8), _price(book, T0 + 9, 760.0, 9)
    book.away.add('price')
    book.missed('price', T0 + 15), book.away.clear()
    assert _signal(book, T0 + 16) == ['t'] and _said(book, T0 + 20) == [('SPY below 730', 16, 16)]
    assert _price(book, T0 + 21, 760.0, 9) == [] and _signal(book, T0 + 22) == []


def test_the_newest_of_a_silence_and_a_signal_is_the_one_that_came_last(book):
    """b at 30, and at 60 a had been silent for a minute: the silence began at 0, and b was kept as the newest."""
    _add(book, when={'any': [{'no': {'signal': 'a'}, 'for': 60}, {'signal': 'b'}]}, repeat=True, when_busy='latest')
    _signal(book, T0 + 30, strategy='b'), book.tick(T0 + 65, T0 + 65)
    call, _why = book.take('default', T0 + 66)
    signal = call['signals'][0]
    assert (signal['merged'], signal['first_at'], signal['last_at'], signal['found'][0]['events'][0]['kind']) == (2, T0 + 30, T0 + 60, 'start')


def test_no_more_is_kept_of_a_silence_than_of_anything_else(book):
    """No price ever came, so nothing is known, and every signal waits; then one comes. What was looked at is bounded, what waits by a larger number, and no silence is invented."""
    _add(book, when={'any': [{'no': {'signal': 'a'}, 'for': 20}, {'price': 'F', 'above': 1000}]}, repeat=True, expires_s=80_000, when_busy='queue:500')
    trigger = book.active()[0]
    for number in range(1, books.MAX_KEPT + 100):
        _signal(book, T0 + 30 * number, strategy='a')
    assert len(trigger.happened) - len(trigger.pending) <= books.MAX_KEPT + 1 and len(trigger.pending) <= books.MAX_PENDING
    end = T0 + 30 * (books.MAX_KEPT + 100)
    _price(book, end - 25, 5.0)
    while book.tick(end, end) or trigger.behind:
        pass
    assert trigger.fired == books.MAX_KEPT + 100 and not trigger.pending and len(trigger.happened) <= books.MAX_KEPT + 1


def test_two_that_have_one_name_are_told_apart(book):
    """A share of F down 8% and an option on it, and March and June of one future, made the same call."""
    _add(book, when={'on': SIGNAL, 'while': {'position': 'any', 'loses_pct': 3}})
    share, option = {'symbol': 'F', 'conId': 5, 'type': 'STK'}, {'symbol': 'F', 'conId': 6, 'type': 'OPT'}
    for conid, instrument, pct in ((5, share, 5.0), (6, option, -8.0)):
        book.level(T0 + 1, conid, 'position', pct, {'kind': 'position', 'symbol': 'F', 'day_pct': pct, 'instrument': instrument})
    book.tick(T0 + 2, T0 + 2)
    assert _signal(book, T0 + 3) == ['t'] and _events(book, T0 + 6)[0]['while'] == [{'kind': 'position', 'of': 'F', 'day_pct': -8.0, 'at': T0 + 1, 'instrument': option}]
    month = lambda which: {'no': {'price': 'ES', 'sectype': 'FUT', 'expiration': which, 'moves_pct': 1}, 'for': 30}
    _add(book, 'u', when={'any': [month('2027-03'), month('2027-06')]}, listings={'1': {'conId': 7}, '3': {'conId': 8}}, now=T0 + 10)
    _price(book, T0 + 11, 100.0, 7), _price(book, T0 + 11, 100.0, 8), _price(book, T0 + 30, 102.0, 7)
    book.tick(T0 + 45, T0 + 45)
    assert _events(book, T0 + 50)[0]['of'] == 'ES FUT 2027-06 moves 1%'


# ── and the tenth ────────────────────────────────────────────────────────────

@pytest.mark.parametrize('order', [(12, 10), (10, 12)])
def test_all_that_comes_at_the_last_moment_is_heard_before_it_is_over(book, order):
    """Order 10 was filled in the second in which the ten were over, and so was order 12, which was read first."""
    _add(book, when={'after': {'order': 'partly_filled'}, 'unless': FILLED, 'within': 10, 'same_order': True})
    def happens(at, kind, number):
        return book.event(at, at, 1, {'kind': kind, 'strategy': 'x', 'symbol': 'F', 'order_id': number})
    happens(T0 + 1, 'partly_filled', 10)
    for number in order:
        happens(T0 + 11, 'filled', number)
    assert book.tick(T0 + 30, T0 + 30) == []


def test_a_file_that_somebody_else_writes_loses_no_price(tmp_path):
    path = str(tmp_path / 'triggers.sqlite')
    book = TriggerBook(path)
    book.db.execute('PRAGMA busy_timeout = 10')
    _add(book, when={'price': 'F', 'rises_pct': 3, 'within': 20})
    _price(book, T0 + 1, 100.0)
    other = sqlite3.connect(path, isolation_level=None)
    other.execute('BEGIN IMMEDIATE')
    with pytest.raises(sqlite3.OperationalError, match='locked'):
        _price(book, T0 + 2, 105.0)
    other.execute('ROLLBACK'), other.close()
    assert _price(book, T0 + 2, 105.0) == ['t']
    book.close()


def test_a_thousand_signals_of_one_strategy_do_not_hold_up_the_others(book):
    import time
    _add(book, when={'count': {'any': [SIGNAL, FILLED]}, 'times': 2, 'within': '1d', 'distinct': 'strategy', 'same_symbol': False}, repeat=True)
    book.unread = {'order'}
    for number in range(1100):
        _signal(book, T0 + number)
    book.unread, trigger = set(), book.active()[0]
    began = time.monotonic()
    for turn in range(5):
        before = time.monotonic()
        book.tick(T0 + 1200, T0 + 1200)
        assert time.monotonic() - before < books.TURN_S + 3
    assert not trigger.pending and len(trigger.happened) <= books.MAX_KEPT and time.monotonic() - began < 15


def test_what_waits_is_in_the_same_order_after_a_restart(tmp_path):
    """A fill and a signal of one instant, in this order in the logs: a signal goes first. Read again from the disk the fill did, and "reported" the join backwards."""
    for restarts in (False, True):
        path = str(tmp_path / f'{restarts}.sqlite')
        book = TriggerBook(path)
        _add(book, 'join', when={'then': [SIGNAL, FILLED], 'within': 10})
        _add(book, 'either', when={'any': [SIGNAL, FILLED]}, repeat=True, cooldown_s=5)
        book.unread = {'signal'}                             # it is locked just now: nobody knows what came before the fill
        _fill(book, T0 + 5), _signal(book, T0 + 5)
        if restarts:
            book.close()
            book = TriggerBook(path)
        book.unread = set()
        book.tick(T0 + 20, {'signal': T0 + 20, 'order': T0 + 20})
        told = {signal['trigger']: [event['kind'] for found in signal['found'] for event in found['events']] for signal in book.take('default', T0 + 30)[0]['signals']}
        assert told == {'join': ['signal', 'filled'], 'either': ['signal']}, restarts
        assert book.db.execute('SELECT COUNT(*) FROM happened WHERE pending = 1').fetchone()[0] == 0
        book.close()
