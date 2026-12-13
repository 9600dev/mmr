"""An exclusion batch is all of it, or none of it (BUG-57).

``mmr strategies exclude-fill 31 424242 32 --reason ...`` answered "no trading
event with id 424242" with fill 31 already excluded: ``set_fill_exclusion``
committed one transaction per id, so a batch refused on a later id had
annotated the ids before it. The command's help says "Annotate BOTH sides of a
round trip"; what the failed command left was one side of it - an unmatched
sell or an open lot, and a realized figure gone from the ledger - and which
side depended on the order the ids were typed in.

The batch is one transaction now, and nothing is written before every id has
been read and checked. That is held here on a real ``EventStore`` over a DuckDB
file, with a second connection that reads what is COMMITTED after every call:

  * exhaustively - over a journal with one of each kind of id (a fill, a fill
    that is already excluded, a fill whose annotation cannot be read, a fill
    whose annotation is JSON but no object, a row that is not a fill, an id
    that does not exist), EVERY batch of one, two and three ids, repeats
    included, in both directions: the call returns and exactly the rows it
    named carry the annotation, or it raises and every row is, byte for byte,
    what it was;
  * the same over longer batches, more kinds of row and any reason text
    (Hypothesis);
  * a batch that is accepted does what it always did: the count, the merge
    into the row's own metadata, an id named twice, the same batch twice;
  * how: one transaction that asks the store twice - one read, one write -
    whatever the size of the batch, because the time it holds the store's file
    is time an order placed by trader_service meanwhile waits; a write that
    fails, before or after it was applied, leaves every row as it was; and an
    id that is not a plain integer is still compared by the database, as it
    always was, under the same batch rule;
  * the command line, through the production parser and dispatcher.

Nothing here says what a fill whose stored annotation is JSON but not an
object (``[1, 2]``, ``7``, ``null``) should answer. Today the call raises on
such a row, in both directions; no test requires that and this file does not
start to. It is held to the batch rule alone: whatever a call does with such a
row, it does not leave half a batch behind.
"""
import datetime as dt
import itertools
import json

import duckdb
import pytest
from hypothesis import given, settings, strategies as st

from command_harness import run_cli
from trader.data.event_store import EventStore, EventType

T0 = dt.datetime(2026, 11, 13, 10, 0)

# The kinds of id a batch can name.
FILL = 'a fill'
UNREADABLE = 'a fill whose annotation cannot be read'        # not JSON, empty, NULL: the annotation replaces it
NOT_AN_OBJECT = 'a fill whose annotation is JSON but no object'
NOT_A_FILL = 'a row that is not a fill'
UNKNOWN = 'an id that does not exist'
ANNOTATABLE = (FILL, UNREADABLE)

NO_SUCH_ID = 424242
ANNOTATION = ('excluded', 'exclude_reason')


class Journal:
    """A real ``EventStore``, and a second connection that reads what is committed.

    The store opens and closes a connection of its own for every call, as it
    does in production. The watching connection belongs to the test: it sees a
    row only once the store's transaction has committed it, and puts the
    journal back between cases.
    """

    def __init__(self, path):
        self.store = EventStore(str(path))
        self.watch = duckdb.connect(str(path))
        self.kinds = {}                     # event id -> the kind of id it is

    def add(self, kind, event_type, action, metadata, *, quantity=10.0, price=100.0, order_id=0,
            strategy='orb_a', conid=1):
        """One stored row, its metadata written as TEXT (what ``json.dumps`` cannot produce included)."""
        self.store.db.execute(self.store._INSERT, [
            event_type.value, T0 + dt.timedelta(seconds=len(self.kinds)), strategy, conid, 'AAA', action,
            quantity, price, order_id, 0.0, 0.0, metadata])
        event_id = self.watch.execute('SELECT max(id) FROM trading_events').fetchone()[0]
        self.kinds[event_id] = kind
        return event_id

    def kind(self, event_id):
        return self.kinds.get(event_id, UNKNOWN)

    def rows(self):
        """Every column of every row, as committed. The metadata is the last column."""
        return self.watch.execute('SELECT * FROM trading_events ORDER BY id').fetchall()

    def put_back(self, rows):
        for row in rows:
            self.watch.execute('UPDATE trading_events SET metadata = ? WHERE id = ?', [row[-1], row[0]])
        assert self.rows() == rows

    def close(self):
        self.watch.close()


@pytest.fixture
def journal(tmp_path):
    built = Journal(tmp_path / 'ledger.duckdb')
    try:
        yield built
    finally:
        built.close()


def _round_trip(journal):
    """BUY 10 @ 100, SELL 10 @ 95: one closed trade, -50.00."""
    buy = journal.add(FILL, EventType.ORDER_FILLED, 'BUY', '{"price_evaluable": true}', order_id=1)
    sell = journal.add(FILL, EventType.ORDER_FILLED, 'SELL', '{"price_evaluable": true}', price=95.0,
                       order_id=2)
    return buy, sell


def _submission(journal):
    return journal.add(NOT_A_FILL, EventType.ORDER_SUBMITTED, 'SELL', '{"notional": 950.0}', price=95.0,
                       order_id=2)


# ---------------------------------------------------------------------------
# The rule, for one call
# ---------------------------------------------------------------------------

def _call(journal, ids, excluded, reason):
    try:
        return 'returned', journal.store.set_fill_exclusion(ids, excluded, reason)
    except Exception as error:      # every way the call fails is a refusal as far as this rule goes
        return 'raised', error


def _object_in(text):
    """What a row's stored metadata holds: its object, or nothing that can be read."""
    try:
        return json.loads(text) if text else {}
    except (TypeError, ValueError):
        return {}


def _what_is_wrong(journal, before, ids, excluded, reason, outcome, after):
    """None when the call kept the rule; otherwise what it did. ``before`` / ``after`` are
    ``Journal.rows()`` around the call."""
    how, value = outcome
    kinds = [journal.kind(event_id) for event_id in ids]

    # 1. All of it, or none of it.
    if how == 'raised':
        if after != before:
            changed = [b[0] for b, a in zip(before, after) if a != b]
            return f'raised {value!r} and left rows {changed} changed'
    else:
        if value != len(ids):
            return f'returned {value!r} for {len(ids)} ids'
        for was, now in zip(before, after):
            if now[:-1] != was[:-1]:
                return f'row {was[0]}: a column other than the metadata changed'
            if was[0] not in ids:
                if now != was:
                    return f'row {was[0]} was not named and its metadata changed'
                continue
            try:
                stored = json.loads(now[-1])
            except (TypeError, ValueError):
                return f'row {was[0]}: stored metadata {now[-1]!r} is not JSON'
            if not isinstance(stored, dict):
                return f'row {was[0]}: stored metadata {now[-1]!r} is not an object'
            carries = {key: stored[key] for key in ANNOTATION if key in stored}
            if carries != ({'excluded': True, 'exclude_reason': reason} if excluded else {}):
                return f'row {was[0]} carries {carries}'
            if journal.kind(was[0]) in ANNOTATABLE:
                # the annotation is added to (taken from) the row's own metadata, not written over it
                kept = {key: item for key, item in _object_in(was[-1]).items() if key not in ANNOTATION}
                if {key: item for key, item in stored.items() if key not in ANNOTATION} != kept:
                    return f'row {was[0]}: {was[-1]!r} became {now[-1]!r}'

    # 2. Which of the two it is.
    if any(kind in (NOT_A_FILL, UNKNOWN) for kind in kinds) and how != 'raised':
        return 'accepted a batch that names an id that is not a fill'
    if all(kind in ANNOTATABLE for kind in kinds) and how != 'returned':
        return f'refused a batch of fills: {value!r}'

    # 3. The refusal names the first id it cannot use, in the words it always had.
    first = next((event_id for event_id, kind in zip(ids, kinds) if kind not in ANNOTATABLE), None)
    if first is not None and journal.kind(first) in (NOT_A_FILL, UNKNOWN):
        if journal.kind(first) == UNKNOWN:
            wording = f'no trading event with id {first}'
        else:
            event_type = next(row[1] for row in before if row[0] == first)
            wording = (f'event {first} is {event_type!r}, not ORDER_FILLED — '
                       'only fills can be excluded from the PnL ledger')
        if type(value) is not ValueError or str(value) != wording:
            return f'raised {value!r}, not ValueError({wording!r})'
    return None


# ---------------------------------------------------------------------------
# Exhaustively, over one of each kind of id
# ---------------------------------------------------------------------------

def _one_of_each(journal):
    """name -> event id. Six ids, one of each kind (two fills: one not excluded, one excluded)."""
    return {
        'fill': journal.add(FILL, EventType.ORDER_FILLED, 'BUY', '{"price_evaluable": true}', order_id=1),
        'excluded fill': journal.add(
            FILL, EventType.ORDER_FILLED, 'SELL',
            '{"excluded": true, "exclude_reason": "an earlier reason", "broker_identity": "U1:perm:9"}',
            price=95.0, order_id=2),
        'unreadable': journal.add(UNREADABLE, EventType.ORDER_FILLED, 'BUY', 'not json', order_id=3),
        'not an object': journal.add(NOT_AN_OBJECT, EventType.ORDER_FILLED, 'SELL', '[1, 2]', order_id=4),
        'not a fill': _submission(journal),
        'unknown': NO_SUCH_ID,
    }


@pytest.mark.parametrize('excluded', [True, False], ids=['exclude', 'include'])
def test_every_batch_of_up_to_three_ids_is_applied_whole_or_not_at_all(journal, excluded):
    ids = _one_of_each(journal)
    before = journal.rows()
    assert len(before) == 5 and sorted(journal.kinds.values()) == sorted(
        [FILL, FILL, UNREADABLE, NOT_AN_OBJECT, NOT_A_FILL])

    wrong, returned, raised = [], 0, 0
    for size in (1, 2, 3):
        for names in itertools.product(ids, repeat=size):
            batch = [ids[name] for name in names]
            outcome = _call(journal, batch, excluded, 'UTC bug')
            after = journal.rows()
            problem = _what_is_wrong(journal, before, batch, excluded, 'UTC bug', outcome, after)
            if problem:
                wrong.append(f'{list(names)}: {problem}')
            returned += outcome[0] == 'returned'
            raised += outcome[0] == 'raised'
            if after != before:
                journal.put_back(before)

    assert not wrong, f'{len(wrong)} of {returned + raised} batches:\n' + '\n'.join(wrong[:12])
    # The table is not vacuous: 6 + 36 + 216 batches; the 3 + 9 + 27 that name fills only are
    # accepted; every batch that names the submission or the unknown id is refused.
    assert returned + raised == 258
    assert returned >= 39
    assert raised >= 258 - (4 + 16 + 64)


# ---------------------------------------------------------------------------
# Longer batches, more kinds of row, any reason
# ---------------------------------------------------------------------------

_FILL_ANNOTATIONS = [
    '{}', '{"price_evaluable": true}', '{"price_evaluable": false, "broker_identity": "U1:perm:111"}',
    '{"excluded": true, "exclude_reason": "earlier"}', '{"excluded": false}',
    '{"exclude_reason": "typed the reason only"}',
    '{"note": "\\u00fcn\\u00efcode", "nested": {"legs": [1, 2.5, null]}, "excluded": 1}',
]
_UNREADABLE_ANNOTATIONS = ['not json', '', None, '{"excluded": tru']
_NOT_OBJECTS = ['[1, 2]', '7', '"text"', 'null', 'true', '0']


def _a_journal_of_every_kind(journal):
    for index, text in enumerate(_FILL_ANNOTATIONS):
        journal.add(FILL, EventType.ORDER_FILLED, 'BUY' if index % 2 == 0 else 'SELL', text, order_id=index + 1)
    for text in _UNREADABLE_ANNOTATIONS:
        journal.add(UNREADABLE, EventType.ORDER_FILLED, 'BUY', text)
    for text in _NOT_OBJECTS:
        journal.add(NOT_AN_OBJECT, EventType.ORDER_FILLED, 'SELL', text)
    for event_type in EventType:
        if event_type is not EventType.ORDER_FILLED:
            journal.add(NOT_A_FILL, event_type, 'SELL', '{"as": "recorded"}')
    return sorted(journal.kinds)


@pytest.fixture(scope='module')
def every_kind(tmp_path_factory):
    built = Journal(tmp_path_factory.mktemp('every-kind') / 'ledger.duckdb')
    try:
        stored = _a_journal_of_every_kind(built)
        yield built, stored, built.rows()
    finally:
        built.close()


def test_the_journal_of_every_kind_holds_what_it_says(every_kind):
    journal, stored, rows = every_kind
    kinds = [journal.kind(event_id) for event_id in stored]
    assert (kinds.count(FILL), kinds.count(UNREADABLE), kinds.count(NOT_AN_OBJECT), kinds.count(NOT_A_FILL)) == (
        7, 4, 6, len(EventType) - 1)
    assert [row[-1] for row in rows][:11] == _FILL_ANNOTATIONS + _UNREADABLE_ANNOTATIONS    # stored as written
    assert len(EventType) - 1 >= 7


_UNKNOWN_IDS = st.sampled_from([NO_SUCH_ID, 0, -1, 10 ** 6])


@settings(max_examples=150, deadline=None)
@given(data=st.data(), excluded=st.booleans(), reason=st.text(max_size=30))
def test_any_batch_is_applied_whole_or_not_at_all(every_kind, data, excluded, reason):
    journal, stored, before = every_kind
    batch = data.draw(st.lists(st.one_of(st.sampled_from(stored), _UNKNOWN_IDS), max_size=8))
    try:
        outcome = _call(journal, batch, excluded, reason)
        after = journal.rows()
        assert _what_is_wrong(journal, before, batch, excluded, reason, outcome, after) is None
        if outcome[0] == 'returned':
            # the same batch again: the same answer, and nothing more is changed
            assert _call(journal, batch, excluded, reason) == outcome
            assert journal.rows() == after
        # The same ids handed over as floats are read one statement each instead of all at
        # once (see the last section): the same rows are named, so the same thing happens.
        journal.put_back(before)
        as_floats = [float(event_id) for event_id in batch]
        the_other_way = _call(journal, as_floats, excluded, reason)
        assert _what_is_wrong(journal, before, as_floats, excluded, reason, the_other_way, journal.rows()) is None
        assert the_other_way[0] == outcome[0] and journal.rows() == after
        if outcome[0] == 'returned':
            assert the_other_way == outcome
        else:
            assert type(the_other_way[1]) is type(outcome[1])
    finally:
        journal.put_back(before)


# ---------------------------------------------------------------------------
# The cases by name
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('position', ['first', 'in the middle', 'last'])
@pytest.mark.parametrize('bad', ['unknown id', 'not a fill'])
def test_a_refused_exclusion_leaves_the_round_trip_in_the_ledger(journal, bad, position):
    buy, sell = _round_trip(journal)
    bad_id = NO_SUCH_ID if bad == 'unknown id' else _submission(journal)
    batch = {'first': [bad_id, buy, sell], 'in the middle': [buy, bad_id, sell], 'last': [buy, sell, bad_id]}[position]
    before = journal.rows()

    with pytest.raises(ValueError, match=str(bad_id)):
        journal.store.set_fill_exclusion(batch, True, 'typo')

    assert journal.rows() == before
    report = journal.store.realized_pnl_by_strategy()
    assert report['excluded_fills'] == 0 and report['unmatched_sells'] == 0
    assert report['strategies']['orb_a']['realized_total'] == pytest.approx(-50.0)
    assert report['strategies']['orb_a']['open_lots'] == []


@pytest.mark.parametrize('position', ['first', 'in the middle', 'last'])
def test_a_refused_inclusion_leaves_the_round_trip_excluded(journal, position):
    """The other direction: `include-fill` with a typo restores neither side."""
    buy, sell = _round_trip(journal)
    assert journal.store.set_fill_exclusion([buy, sell], True, 'UTC bug') == 2
    batch = {'first': [NO_SUCH_ID, buy, sell], 'in the middle': [buy, NO_SUCH_ID, sell],
             'last': [buy, sell, NO_SUCH_ID]}[position]
    before = journal.rows()

    with pytest.raises(ValueError, match=f'no trading event with id {NO_SUCH_ID}'):
        journal.store.set_fill_exclusion(batch, False)

    assert journal.rows() == before
    report = journal.store.realized_pnl_by_strategy()
    assert report['excluded_fills'] == 2 and report['strategies'] == {}
    assert {row[-1] for row in journal.rows()} == {
        '{"price_evaluable": true, "excluded": true, "exclude_reason": "UTC bug"}'}


def test_the_refusal_names_the_first_id_it_cannot_use(journal):
    buy, sell = _round_trip(journal)
    submitted = _submission(journal)
    with pytest.raises(ValueError) as refused:
        journal.store.set_fill_exclusion([buy, submitted, NO_SUCH_ID, sell], True, 'x')
    assert str(refused.value) == (f"event {submitted} is 'ORDER_SUBMITTED', not ORDER_FILLED — "
                                  'only fills can be excluded from the PnL ledger')
    with pytest.raises(ValueError) as refused:
        journal.store.set_fill_exclusion([buy, NO_SUCH_ID, submitted, sell], True, 'x')
    assert str(refused.value) == f'no trading event with id {NO_SUCH_ID}'


@pytest.mark.parametrize('text', _NOT_OBJECTS)
@pytest.mark.parametrize('excluded', [True, False], ids=['exclude', 'include'])
def test_a_batch_that_fails_on_an_annotation_that_is_no_object_changes_nothing_either(journal, text, excluded):
    """Not one of the two refusals, and how the call answers for such a row is not held here;
    that the fills named before it are left alone is."""
    buy, sell = _round_trip(journal)
    if not excluded:
        journal.store.set_fill_exclusion([buy, sell], True, 'UTC bug')      # so that including them changes them
    odd = journal.add(NOT_AN_OBJECT, EventType.ORDER_FILLED, 'SELL', text, order_id=3)
    before = journal.rows()
    outcome = _call(journal, [buy, odd, sell], excluded, 'x')
    assert _what_is_wrong(journal, before, [buy, odd, sell], excluded, 'x', outcome, journal.rows()) is None
    if outcome[0] == 'raised':
        assert journal.rows() == before


def test_an_id_named_twice_is_counted_twice_and_annotated_once(journal):
    buy, sell = _round_trip(journal)
    assert journal.store.set_fill_exclusion([buy, buy, sell, buy], True, 'UTC bug') == 4
    assert [row[-1] for row in journal.rows()] == [
        '{"price_evaluable": true, "excluded": true, "exclude_reason": "UTC bug"}'] * 2
    assert journal.store.realized_pnl_by_strategy()['excluded_fills'] == 2

    assert journal.store.set_fill_exclusion([sell, sell], False) == 2
    assert [row[-1] for row in journal.rows()] == [
        '{"price_evaluable": true, "excluded": true, "exclude_reason": "UTC bug"}', '{"price_evaluable": true}']


def test_excluding_twice_is_excluding_once(journal):
    buy, sell = _round_trip(journal)
    assert journal.store.set_fill_exclusion([buy, sell], True, 'UTC bug') == 2
    once = journal.rows()
    assert journal.store.set_fill_exclusion([buy, sell], True, 'UTC bug') == 2
    assert journal.rows() == once
    # ... and a second reason replaces the first; it is not added beside it
    assert journal.store.set_fill_exclusion([sell], True, 'another reason') == 1
    assert json.loads(journal.rows()[1][-1]) == {
        'price_evaluable': True, 'excluded': True, 'exclude_reason': 'another reason'}


def test_what_an_accepted_batch_stores_is_what_it_always_stored(journal):
    """Byte for byte, for each shape of stored metadata: the annotation is appended to the
    row's own object, replaces what cannot be read, and comes off without a trace."""
    stored = ['{"price_evaluable": true}', '{}', 'not json', '', None,
              '{"exclude_reason": "old", "a": 1, "excluded": true, "b": [2]}']
    ids = [journal.add(FILL if text and text.startswith('{') else UNREADABLE, EventType.ORDER_FILLED, 'BUY',
                       text, order_id=index + 1) for index, text in enumerate(stored)]

    assert journal.store.set_fill_exclusion(ids, True, 'r "quoted" é') == 6
    assert [row[-1] for row in journal.rows()] == [
        '{"price_evaluable": true, "excluded": true, "exclude_reason": "r \\"quoted\\" \\u00e9"}',
        '{"excluded": true, "exclude_reason": "r \\"quoted\\" \\u00e9"}',
        '{"excluded": true, "exclude_reason": "r \\"quoted\\" \\u00e9"}',
        '{"excluded": true, "exclude_reason": "r \\"quoted\\" \\u00e9"}',
        '{"excluded": true, "exclude_reason": "r \\"quoted\\" \\u00e9"}',
        '{"exclude_reason": "r \\"quoted\\" \\u00e9", "a": 1, "excluded": true, "b": [2]}']

    assert journal.store.set_fill_exclusion(list(reversed(ids)), False, 'ignored') == 6
    assert [row[-1] for row in journal.rows()] == [
        '{"price_evaluable": true}', '{}', '{}', '{}', '{}', '{"a": 1, "b": [2]}']


# ---------------------------------------------------------------------------
# How: one transaction holding one read and one write, whatever the size of the batch
# ---------------------------------------------------------------------------
#
# The store's file is shared with trader_service: its order tracker delivers every submission's
# audit row through it while the placement waits. An exit goes out when that wait
# (TradeExecutioner.AUDIT_TIMEOUT_S) runs out, the file still held
# (tests/test_event_loop_heartbeat_under_storage.py); an opening order whose row cannot be
# delivered is refused (tests/invariants/test_gates_both_paths.py). What a batch costs an order
# placed meanwhile is the time it holds the file, so it asks the store twice and no more.
# Measured with another process running the batch while an exit was placed: one transaction
# per id (before) let the exit out between two ids after 0.02 to 2.3 s; a statement per id
# inside ONE transaction held the file about 1 s for 1,000 ids and 3.5 to 4.6 s for 5,000, and
# the exit beside the 5,000 went out after 5 s with its audit undelivered; one read and one
# write hold it 0.02 to 0.13 s for 100 to 5,000 ids, and the exit went out after 0.03 to 0.28 s.

class _Statements:
    """A connection that records every statement and can fail the write, before or after it
    has been applied."""

    def __init__(self, connection, log, fail_write=None):
        self._connection, self._log, self._fail_write = connection, log, fail_write

    def execute(self, sql, parameters=None):
        verb = sql.split()[0].upper()
        self._log.append((verb, list(parameters or [])))
        if verb == 'UPDATE' and self._fail_write == 'before it is applied':
            raise duckdb.IOException('could not write: no space left on device')
        result = self._connection.execute(sql, parameters) if parameters is not None else self._connection.execute(sql)
        if verb == 'UPDATE' and self._fail_write == 'after it is applied':
            raise duckdb.IOException('could not write: no space left on device')
        return result


def _watched(journal, monkeypatch, fail_write=None):
    """Hand the store's own transactions a recording connection. Returns (transactions, statements)."""
    transactions, statements = [], []
    real = journal.store.db.execute_atomic

    def execute_atomic(callback):
        transactions.append(len(statements))
        return real(lambda connection: callback(_Statements(connection, statements, fail_write)))

    monkeypatch.setattr(journal.store.db, 'execute_atomic', execute_atomic)
    return transactions, statements


def _many_fills(journal, count):
    """``count`` fills written in one statement; returns their ids."""
    first = (journal.watch.execute('SELECT max(id) FROM trading_events').fetchone()[0] or 0) + 1
    journal.watch.execute(
        "INSERT INTO trading_events SELECT nextval('trading_events_id_seq'), 'ORDER_FILLED', "
        "TIMESTAMP '2026-11-13 10:00:00' + to_seconds(i), 'orb_a', 1, 'AAA', "
        "CASE WHEN i % 2 = 0 THEN 'BUY' ELSE 'SELL' END, 10.0, 100.0, i, 0.0, 0.0, '{\"price_evaluable\": true}' "
        "FROM range(?) t(i)", [count])
    ids = [row[0] for row in journal.watch.execute(
        'SELECT id FROM trading_events WHERE id >= ? ORDER BY id', [first]).fetchall()]
    assert len(ids) == count
    journal.kinds.update(dict.fromkeys(ids, FILL))
    return ids


def test_a_batch_is_one_transaction_holding_one_read_and_one_write(journal, monkeypatch):
    buy, sell = _round_trip(journal)
    third = journal.add(FILL, EventType.ORDER_FILLED, 'BUY', '{}', order_id=3)
    transactions, statements = _watched(journal, monkeypatch)

    assert journal.store.set_fill_exclusion([third, buy, sell, buy], True, 'UTC bug') == 4

    assert transactions == [0]                                               # one, for the whole batch
    (read, asked), (write, written) = statements
    assert (read, write) == ('SELECT', 'UPDATE')
    assert asked == [[third, buy, sell, buy]]                                # the ids as given
    assert written == [[third, buy, sell], [                                 # each row once, with its own text
        '{"excluded": true, "exclude_reason": "UTC bug"}',
        '{"price_evaluable": true, "excluded": true, "exclude_reason": "UTC bug"}',
        '{"price_evaluable": true, "excluded": true, "exclude_reason": "UTC bug"}']]


@pytest.mark.parametrize('size', [1, 2, 300, 3000])
def test_a_batch_asks_the_store_twice_whatever_its_size(journal, monkeypatch, size):
    ids = _many_fills(journal, size)
    transactions, statements = _watched(journal, monkeypatch)

    assert journal.store.set_fill_exclusion(ids, True, 'UTC bug') == size

    assert transactions == [0] and [verb for verb, _ in statements] == ['SELECT', 'UPDATE']
    assert {row[-1] for row in journal.rows()} == {
        '{"price_evaluable": true, "excluded": true, "exclude_reason": "UTC bug"}'}
    assert journal.store.realized_pnl_by_strategy()['excluded_fills'] == size


def test_a_refused_batch_has_written_nothing_not_even_inside_its_transaction(journal, monkeypatch):
    """The refusal does not lean on the rollback: the bad id is found before anything is written."""
    buy, sell = _round_trip(journal)
    transactions, statements = _watched(journal, monkeypatch)

    with pytest.raises(ValueError):
        journal.store.set_fill_exclusion([buy, sell, NO_SUCH_ID], True, 'typo')

    assert transactions == [0]
    assert [verb for verb, _ in statements] == ['SELECT']


@pytest.mark.parametrize('failing', ['before it is applied', 'after it is applied'])
def test_a_write_that_fails_leaves_every_row_as_it_was(journal, monkeypatch, failing):
    """The write is inside the transaction: one that was applied and then failed is taken back."""
    buy, sell = _round_trip(journal)
    third = journal.add(FILL, EventType.ORDER_FILLED, 'BUY', '{}', order_id=3)
    before = journal.rows()
    _transactions, statements = _watched(journal, monkeypatch, fail_write=failing)

    with pytest.raises(duckdb.IOException, match='no space left'):
        journal.store.set_fill_exclusion([buy, sell, third], True, 'UTC bug')

    assert [verb for verb, _ in statements] == ['SELECT', 'UPDATE']
    assert journal.rows() == before
    assert journal.store.realized_pnl_by_strategy()['excluded_fills'] == 0


# An id that is not a plain integer. The command line makes every id an integer and so do the
# store's own listings; a caller that hands over anything else gets what it always got - the
# database compares it, one statement an id - and the batch rule with it.

def test_an_id_that_is_not_a_plain_integer_is_compared_by_the_database_as_it_always_was(journal, monkeypatch):
    buy, sell = _round_trip(journal)
    transactions, statements = _watched(journal, monkeypatch)

    assert journal.store.set_fill_exclusion([float(buy), str(sell), float(buy)], True, 'UTC bug') == 3

    assert transactions == [0]
    assert [verb for verb, _ in statements] == ['SELECT', 'SELECT', 'SELECT', 'UPDATE']
    assert statements[-1][1][0] == [buy, sell]                               # written under the rows' own ids
    assert journal.store.realized_pnl_by_strategy()['excluded_fills'] == 2


@pytest.mark.parametrize('odd', [float(NO_SUCH_ID), None, 'abc', 2 ** 63, [1], 1.5], ids=repr)
@pytest.mark.parametrize('position', ['first', 'in the middle', 'last'])
def test_a_batch_with_an_id_the_database_cannot_use_changes_nothing_either(journal, odd, position):
    buy, sell = _round_trip(journal)
    batch = {'first': [odd, buy, sell], 'in the middle': [buy, odd, sell], 'last': [buy, sell, odd]}[position]
    before = journal.rows()

    with pytest.raises(Exception):
        journal.store.set_fill_exclusion(batch, True, 'typo')

    assert journal.rows() == before


def test_the_refusal_names_an_odd_id_as_it_was_given(journal):
    buy, sell = _round_trip(journal)
    for odd, named in ((float(NO_SUCH_ID), '424242.0'), (None, 'None'), (2 ** 63, str(2 ** 63)), (1.5, '1.5')):
        with pytest.raises(ValueError) as refused:
            journal.store.set_fill_exclusion([buy, odd, sell], True, 'typo')
        assert str(refused.value) == f'no trading event with id {named}'
    # ... and the first id that cannot be used is still the one that is named, whatever follows
    # it: a text that is no number, or an integer too large for the database to bind at all
    for after_it in ('abc', 10 ** 40):
        with pytest.raises(ValueError, match=f'no trading event with id {NO_SUCH_ID}'):
            journal.store.set_fill_exclusion([buy, NO_SUCH_ID, after_it], True, 'typo')
    assert journal.store.realized_pnl_by_strategy()['excluded_fills'] == 0


@pytest.mark.parametrize('nothing', [[], (), iter(())], ids=['list', 'tuple', 'iterator'])
def test_an_empty_batch_annotates_nothing_and_does_not_open_the_store(journal, monkeypatch, nothing):
    _round_trip(journal)
    before = journal.rows()
    transactions, _statements = _watched(journal, monkeypatch)
    assert journal.store.set_fill_exclusion(nothing, True, 'x') == 0
    assert transactions == [] and journal.rows() == before


def test_ids_are_taken_from_any_iterable_once(journal):
    buy, sell = _round_trip(journal)
    assert journal.store.set_fill_exclusion(iter([buy, sell]), True, 'x') == 2
    assert journal.store.realized_pnl_by_strategy()['excluded_fills'] == 2
    with pytest.raises(TypeError):
        journal.store.set_fill_exclusion(None, True, 'x')                  # not a batch at all: as before


# ---------------------------------------------------------------------------
# The command line: production parser and dispatcher
# ---------------------------------------------------------------------------

@pytest.fixture
def typed(journal, monkeypatch, capsys):
    """Run `mmr --json strategies <words>` on the journal's file; returns the printed payload."""
    from types import SimpleNamespace

    from trader.container import Container

    path = journal.store.duckdb_path
    monkeypatch.setattr(Container, 'instance', classmethod(
        lambda cls: SimpleNamespace(config=lambda: {'duckdb_path': path})))
    monkeypatch.delenv('MMR_ROLE', raising=False)

    def run(*words):
        capsys.readouterr()
        assert run_cli(None, ['strategies', *[str(word) for word in words]]) is True
        return json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    return run


def test_exclude_fill_with_a_typo_among_its_ids_reports_failure_and_excludes_nothing(journal, typed):
    buy, sell = _round_trip(journal)
    before = journal.rows()

    said = typed('exclude-fill', buy, NO_SUCH_ID, sell, '--reason', 'UTC bug')

    assert said == {'success': False, 'message': f'no trading event with id {NO_SUCH_ID}'}
    assert journal.rows() == before
    assert journal.store.realized_pnl_by_strategy()['excluded_fills'] == 0
    assert [fill['excluded'] for fill in typed('fills')['data']['fills']] == [False, False]
    # ... and the corrected command does the whole of it
    assert typed('exclude-fill', buy, sell, '--reason', 'UTC bug') == {
        'success': True, 'message': '2 fill(s) excluded from the PnL ledger'}
    assert [fill['excluded'] for fill in typed('fills')['data']['fills']] == [True, True]


def test_include_fill_with_a_typo_among_its_ids_reports_failure_and_restores_nothing(journal, typed):
    buy, sell = _round_trip(journal)
    submitted = _submission(journal)
    typed('exclude-fill', buy, sell, '--reason', 'UTC bug')
    before = journal.rows()

    said = typed('include-fill', sell, submitted, buy)

    assert said['success'] is False and str(submitted) in said['message'] and 'ORDER_SUBMITTED' in said['message']
    assert journal.rows() == before
    assert [fill['excluded'] for fill in typed('fills')['data']['fills']] == [True, True]
    assert typed('include-fill', sell, buy) == {
        'success': True, 'message': '2 fill(s) restored to the PnL ledger'}
    assert [fill['excluded'] for fill in typed('fills')['data']['fills']] == [False, False]
