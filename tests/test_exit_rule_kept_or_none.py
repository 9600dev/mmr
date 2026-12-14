"""A fill is applied whatever exit rule its intent carries (decision 8 of 2026-12-13, unit D71).

``AutoExecState.apply_fill`` is the one place a fill becomes attributed inventory. It bound
the intent's ``max_hold_bars`` and ``close_by_time`` into the holding's row inside the
transaction that applies the fill:

  BUG-08  a ``max_hold_bars`` the BIGINT column cannot take - ``[20]`` (the tuple of a
          trailing comma, after the intent journal), ``'abc'``, a mapping - made the
          statement raise, the transaction roll back, and the same on every later pass: the
          broker held the shares and no holding recorded them;
  BUG-40  a ``close_by_time`` that carries a timezone was stored, and every later time-exit
          check for the holding raised; a text that is no time made the read of every
          holding raise.

The owner's answer: "no order refused; when the rule cannot be stored at apply_fill store
none and log an ERROR ... The holding loses its time exit, keeps stop / strategy SELL /
mmr close". So each of the two fields is recorded as given when it can be kept and as none
when it cannot, the fill is applied either way, and one ERROR per intent says so.

This file holds the record itself, at ``AutoExecState``. What reaches the broker around such
a holding is tests/test_exit_rule_record_exits_at_the_broker.py.
"""
import datetime as dt
import json
import logging

import duckdb
import pandas as pd
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from trader.strategy.auto_executor import AutoExecState, check_time_exit, kept_close_by_time

OWNER, CONID = 'orb_test', 1111
BAR = pd.Timestamp('2026-07-06 10:39:00')
UTC = dt.timezone.utc


@pytest.fixture
def state(tmp_path):
    return AutoExecState(str(tmp_path / 'exit_rule.duckdb'))


def an_open(intent_id='auto-1', *, bar=BAR, **rule) -> dict:
    """An OPEN intent as the journal hands it back: its payload has been through JSON, which
    is where a tuple becomes a list."""
    payload = dict(bar_ts=bar.isoformat(), quantity=10, proposal_id=7, intent_created_at=1_780_000_000.0, **rule)
    return dict(intent_id=intent_id, strategy=OWNER, conid=CONID, kind='OPEN', payload=json.loads(json.dumps(payload)))


def stored_rule(state):
    """(close_by_time, max_hold_bars) of the open holding, as the columns hold them."""
    return state.db.execute(
        "SELECT close_by_time, max_hold_bars FROM auto_exec_positions "
        "WHERE strategy=? AND conid=? AND status='OPEN'", [OWNER, CONID], fetch='one')


def what_the_column_stores(state, value):
    """The oracle: ``value`` bound straight into a BIGINT column, which is what apply_fill did
    with it before this unit. The number stored, or the store's exception."""
    def _bind(conn):
        conn.execute('CREATE OR REPLACE TABLE the_column_itself (max_hold_bars BIGINT)')
        conn.execute('INSERT INTO the_column_itself VALUES (?)', [value])
        return conn.execute('SELECT max_hold_bars FROM the_column_itself').fetchone()[0]
    try:
        return state.db.execute_atomic(_bind)
    except duckdb.Error as refused:
        return refused


def errors(caplog):
    return [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR]


# ---------------------------------------------------------------------------
# max_hold_bars: what stored before is stored the same; what raised is none, and the fill is applied
# ---------------------------------------------------------------------------

NAN, INF = float('nan'), float('inf')
HOLDING_PERIODS = [
    None, 1, 20, 0, -1, True, False, 2.5, 3.5, 2.4999, 0.5, -0.5, '5', '5.7', '6.5', ' 7 ', '1e3', '0x10', '',
    'abc', 'true', [20], [], [1, 2], {'bars': 20}, {}, 2 ** 63 - 1, -2 ** 63, 2 ** 63, -2 ** 63 - 1, NAN, INF,
    -INF, 1e30, 9.223372036854775e18, '9223372036854775808',
    # these three the store does not refuse with a conversion error: its binder cannot take the Python value
    10 ** 40, [1, [2]], '\ud800',
]


@pytest.mark.parametrize('add', [False, True], ids=['a new holding', 'an add to a stack'])
@pytest.mark.parametrize('value', HOLDING_PERIODS, ids=repr)
def test_a_holding_period_is_stored_as_the_column_stored_it_or_as_none_and_the_fill_is_applied(
        state, caplog, value, add):
    """The differential of the brief. Left: the value bound into the column (the code before).
    Right: apply_fill. Where the column took the value, the same number is stored and nothing
    is said. Where it raised, the fill is applied all the same, the field is none, and there is
    one ERROR."""
    before = what_the_column_stores(state, value)
    if add:
        assert state.apply_fill(an_open('auto-0', max_hold_bars=3, close_by_time='15:45:00'), 4) == 4
    caplog.clear()

    with caplog.at_level(logging.ERROR, logger='auto_executor'):
        assert state.apply_fill(an_open(max_hold_bars=value, bar=BAR + pd.Timedelta(minutes=1)), 10) == 10

    held = state.open_position(OWNER, CONID)
    assert held['quantity'] == (14 if add else 10) and held['lots'] == (2 if add else 1)
    assert held['entry_bar_ts'] == (BAR + pd.Timedelta(minutes=1)).to_pydatetime()
    if isinstance(before, Exception):
        assert stored_rule(state) == (None, None)
        said, = errors(caplog)
        assert 'max_hold_bars=' in said and 'is not a whole number of bars the store accepts' in said
    else:
        assert stored_rule(state) == (None, before) and type(held['max_hold_bars']) is type(before)
        assert errors(caplog) == []


def test_the_message_names_the_holding_the_intent_the_field_and_the_value_and_says_what_remains(state, caplog):
    with caplog.at_level(logging.ERROR, logger='auto_executor'):
        state.apply_fill(an_open('auto-77', max_hold_bars=(20,)), 10)
    said, = errors(caplog)
    assert said == (
        "auto-executor: orb_test conId 1111 intent auto-77: max_hold_bars=[20] is not a whole number of bars the "
        "store accepts; the holding is recorded WITHOUT that time exit; its stop, the strategy's SELL and "
        "`mmr close` remain")


# ---------------------------------------------------------------------------
# close_by_time: kept when it reads back as no rule or as a time without a timezone
# ---------------------------------------------------------------------------

CLOSE_BY = [
    # the payload's value                  what is kept            why not
    (None,                                 None,                   None),
    ('',                                   '',                     None),
    ('15:45:00',                           '15:45:00',             None),
    ('15:45',                              '15:45',                None),
    ('00:00:00',                           '00:00:00',             None),
    ('15:45:00.250000',                    '15:45:00.250000',      None),
    ('15:45:00+00:00',                     None,                   'carries a timezone'),
    ('15:45:00-05:00',                     None,                   'carries a timezone'),
    ('15:45:00Z',                          None,                   'carries a timezone'),
    ('2026-07-06',                         None,                   'is not a time of day'),
    ('2026-07-06T15:45:00',                None,                   'is not a time of day'),
    ('soon',                               None,                   'is not a time of day'),
    ('25:00',                              None,                   'is not a time of day'),
    (' ',                                  None,                   'is not a time of day'),
    (1545,                                 None,                   'is not a time of day'),
    (15.45,                                None,                   'is not a time of day'),
    (True,                                 None,                   'is not a time of day'),
    ([15, 45],                             None,                   'is not a time of day'),
    ({'hour': 15},                         None,                   'is not a time of day'),
]


@pytest.mark.parametrize('given_, kept, why', CLOSE_BY, ids=[repr(row[0]) for row in CLOSE_BY])
def test_which_close_by_time_is_kept(given_, kept, why):
    assert kept_close_by_time(given_) == (kept, why)


@pytest.mark.parametrize('add', [False, True], ids=['a new holding', 'an add to a stack'])
@pytest.mark.parametrize('given_, kept, why', CLOSE_BY, ids=[repr(row[0]) for row in CLOSE_BY])
def test_a_close_by_time_is_recorded_as_given_or_as_none_and_the_fill_is_applied(
        state, caplog, given_, kept, why, add):
    if add:
        assert state.apply_fill(an_open('auto-0', max_hold_bars=3, close_by_time='15:45:00'), 4) == 4
    caplog.clear()

    with caplog.at_level(logging.ERROR, logger='auto_executor'):
        assert state.apply_fill(an_open(close_by_time=given_, bar=BAR + pd.Timedelta(minutes=1)), 10) == 10

    assert stored_rule(state) == (kept, None)
    held = state.open_position(OWNER, CONID)
    assert held['quantity'] == (14 if add else 10)
    assert held['close_by_time'] == (dt.time.fromisoformat(kept) if kept else None)
    if why is None:
        assert errors(caplog) == []
    else:
        said, = errors(caplog)
        assert f'close_by_time={given_!r} {why}' in said


def a_naive_time_text():
    return st.times().map(lambda t: t.isoformat())


TEXTS = st.one_of(
    st.text(max_size=12),
    a_naive_time_text(),
    st.times(timezones=st.sampled_from([UTC, dt.timezone(dt.timedelta(hours=-5)), dt.timezone(dt.timedelta(
        hours=5, minutes=30))])).map(lambda t: t.isoformat()),
    st.dates().map(lambda d: d.isoformat()),
    st.datetimes().map(lambda d: d.isoformat()),
    a_naive_time_text().map(lambda text: 'T' + text),
    a_naive_time_text().map(lambda text: text + 'Z'),
    a_naive_time_text().map(lambda text: text[:5]),
    st.sampled_from(['', ' ', '24:00', '15', '1545', '15:45:00,5', '15:45:60', '\x00', '\ud800', '１５:４５']),
)
BARS = st.one_of(
    st.datetimes(min_value=dt.datetime(2020, 1, 1), max_value=dt.datetime(2030, 1, 1)).map(pd.Timestamp),
    st.datetimes(min_value=dt.datetime(2020, 1, 1), max_value=dt.datetime(2030, 1, 1),
                 timezones=st.just(UTC)).map(pd.Timestamp),
    st.datetimes(min_value=dt.datetime(2020, 1, 1), max_value=dt.datetime(2030, 1, 1)),
)


# what an intent's payload can hold in the field: it is stored as JSON
PAYLOAD_VALUES = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats() | TEXTS,
    lambda inner: st.lists(inner, max_size=3) | st.dictionaries(st.text(max_size=3), inner, max_size=3),
    max_leaves=4)


@settings(max_examples=600, deadline=None)
@given(value=PAYLOAD_VALUES)
def test_what_is_kept_is_the_text_as_given_and_reads_as_no_rule_or_a_time_without_a_timezone(value):
    """The function's contract, stated here as well: no symbolic checker runs it (it cannot
    import the executor's module), so its domain is sampled."""
    kept, why = kept_close_by_time(value)
    if kept is None:
        assert (why is None) == (value is None)
        assert why in (None, 'carries a timezone', 'is not a time of day')
        if why == 'carries a timezone':
            assert dt.time.fromisoformat(value).tzinfo is not None
    else:
        assert isinstance(value, str) and kept == value and why is None
        assert kept == '' or dt.time.fromisoformat(kept).tzinfo is None


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(text=TEXTS, bar=BARS, bars_held=st.integers(0, 500))
def test_no_text_makes_a_later_read_or_time_exit_check_raise(state, text, bar, bars_held):
    """Whatever the intent carried: what is recorded can be read back by both readers of a
    holding and compared with any bar."""
    for table in ('auto_exec_positions', 'auto_exec_fill_progress', 'auto_exec_cost_events'):
        state.db.execute(f'DELETE FROM {table}')
    kept, why = kept_close_by_time(text)
    assert kept in (None, text) and (why is None) == (kept is not None)

    assert state.apply_fill(an_open(close_by_time=text, max_hold_bars=5), 10) == 10

    held = state.open_position(OWNER, CONID)
    (snapshot,), _checkpoints = state.ownership_snapshot([])
    assert held['close_by_time'] == snapshot['close_by_time']
    assert held['close_by_time'] is None or held['close_by_time'].tzinfo is None
    reason = check_time_exit(bar, bars_held, held['close_by_time'], held['max_hold_bars'])
    assert reason is None or reason.startswith(('max_hold_bars=', 'close_by_time='))


# ---------------------------------------------------------------------------
# Per field (R3), per intent (the ERROR), and latest-BUY-wins for an add (rule 5)
# ---------------------------------------------------------------------------

def test_a_field_that_can_be_kept_is_kept_beside_one_that_cannot(state, caplog):
    """A flatten at 15:45 that can be honoured is not discarded because the bar count beside
    it was a tuple - and the other way round."""
    with caplog.at_level(logging.ERROR, logger='auto_executor'):
        state.apply_fill(an_open(max_hold_bars=(20,), close_by_time='15:45:00'), 10)
    assert stored_rule(state) == ('15:45:00', None)
    held = state.open_position(OWNER, CONID)
    assert check_time_exit(pd.Timestamp('2026-07-06 15:45:00'), 1, held['close_by_time'],
                           held['max_hold_bars']) == 'close_by_time=15:45:00'
    said, = errors(caplog)
    assert 'max_hold_bars=[20]' in said and 'close_by_time' not in said


def test_the_other_field_is_kept_when_the_time_of_day_cannot_be(state, caplog):
    with caplog.at_level(logging.ERROR, logger='auto_executor'):
        state.apply_fill(an_open(max_hold_bars=5, close_by_time='15:45:00+00:00'), 10)
    assert stored_rule(state) == (None, 5)
    held = state.open_position(OWNER, CONID)
    assert check_time_exit(BAR, 5, held['close_by_time'], held['max_hold_bars']) == 'max_hold_bars=5'
    said, = errors(caplog)
    assert "close_by_time='15:45:00+00:00' carries a timezone" in said and 'max_hold_bars' not in said


def test_both_fields_dropped_are_one_error(state, caplog):
    with caplog.at_level(logging.ERROR, logger='auto_executor'):
        state.apply_fill(an_open(max_hold_bars='abc', close_by_time='soon'), 10)
    assert stored_rule(state) == (None, None)
    said, = errors(caplog)
    assert "close_by_time='soon' is not a time of day and max_hold_bars='abc' is not a whole number" in said


def test_one_error_per_intent_however_many_fills_its_order_has(state, caplog):
    """apply_fill runs again for every later fill of the same order, and on every pass."""
    first, second = an_open('auto-1', max_hold_bars=(20,)), an_open('auto-2', max_hold_bars='abc')
    with caplog.at_level(logging.ERROR, logger='auto_executor'):
        assert state.apply_fill(first, 0) == 0          # working, nothing filled: nothing recorded, nothing said
        assert errors(caplog) == []
        assert state.apply_fill(first, 3) == 3
        assert state.apply_fill(first, 3) == 0
        assert state.apply_fill(first, 7) == 4
        assert state.apply_fill(first, 10) == 3
        assert len(errors(caplog)) == 1
        assert state.apply_fill(second, 5) == 5         # an add, by another intent: its own ERROR
        assert state.apply_fill(second, 10) == 5
    one, other = errors(caplog)
    assert 'intent auto-1' in one and 'intent auto-2' in other
    assert state.open_position(OWNER, CONID)['quantity'] == 20


def test_an_add_whose_rule_cannot_be_kept_replaces_the_stacks_rule_with_none(state, caplog):
    """Latest-BUY-wins, as for an add whose rule can be stored - and as for an add that
    carries no rule at all, which is the control here."""
    state.apply_fill(an_open('auto-0', max_hold_bars=3, close_by_time='15:45:00'), 4)
    assert stored_rule(state) == ('15:45:00', 3)
    with caplog.at_level(logging.ERROR, logger='auto_executor'):
        state.apply_fill(an_open('auto-1', max_hold_bars=(20,), close_by_time='15:50:00+00:00'), 10)
    assert stored_rule(state) == (None, None) and len(errors(caplog)) == 1

    control = AutoExecState(state.db.db_path.replace('exit_rule', 'control'))
    control.apply_fill(an_open('auto-0', max_hold_bars=3, close_by_time='15:45:00'), 4)
    control.apply_fill(an_open('auto-1'), 10)
    assert stored_rule(control) == (None, None)


# ---------------------------------------------------------------------------
# Only the store refusing THE VALUE means none
# ---------------------------------------------------------------------------

def _the_store_cannot_be_asked(state, monkeypatch, error, *, also_the_control=True):
    """The statement that asks the store about a value raises ``error`` - for the value, and
    (unless told otherwise) for any other value as well."""
    execute = state.db.execute
    asked = []

    def unanswered(query, params=None, fetch='none'):
        if 'CAST(? AS BIGINT)' in query:
            asked.append(params)
            if also_the_control or len(asked) == 1:
                raise error
        return execute(query, params, fetch)

    monkeypatch.setattr(state.db, 'execute', unanswered)
    return asked


@pytest.mark.parametrize('error', [
    duckdb.IOException('IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held'),
    duckdb.IOException('IO Error: Cannot open file "mmr.duckdb": Input/output error'),
    duckdb.InvalidInputException('Invalid Input Error: Attempting to execute an unsuccessful or closed pending '
                                 'query result'),
    duckdb.InternalException('INTERNAL Error: something else'),
    OSError(5, 'Input/output error'),
], ids=['a lock that is not released', 'an I/O error', 'the binder, for every value', 'an internal error',
        'the operating system'])
@pytest.mark.parametrize('value, kept', [('5', 5), (2.5, 2), (True, 1)], ids=repr)
def test_a_store_that_cannot_be_asked_is_not_a_rule_that_cannot_be_kept(state, monkeypatch, caplog, error, value,
                                                                         kept):
    """The exception propagates, no holding is written with none, and the next pass applies
    the fill with the value kept - as a store outage is treated today."""
    intent = an_open(max_hold_bars=value, close_by_time='15:45:00')
    with monkeypatch.context() as outage, caplog.at_level(logging.ERROR, logger='auto_executor'):
        _the_store_cannot_be_asked(state, outage, error)
        with pytest.raises(type(error)):
            state.apply_fill(intent, 10)
    assert state.open_position(OWNER, CONID) is None and errors(caplog) == []
    assert state.db.execute('SELECT COUNT(*) FROM auto_exec_fill_progress', fetch='one') == (0,)

    assert state.apply_fill(intent, 10) == 10
    assert stored_rule(state) == ('15:45:00', kept)


def test_a_value_the_binder_refuses_is_none_when_the_same_question_is_answered_for_another_value(
        state, monkeypatch, caplog):
    """An integer beyond 128 bits never reaches the store's conversion: its binder raises
    InvalidInputException, a type that does not by itself say the VALUE was at fault. The same
    statement asked with a value that stores settles it."""
    asked = _the_store_cannot_be_asked(
        state, monkeypatch, duckdb.InvalidInputException('Invalid Input Error: Python integer too large'),
        also_the_control=False)
    with caplog.at_level(logging.ERROR, logger='auto_executor'):
        assert state.apply_fill(an_open(max_hold_bars=[10 ** 40]), 10) == 10
    assert asked == [[[10 ** 40]], [1]]
    assert stored_rule(state) == (None, None) and len(errors(caplog)) == 1


@pytest.mark.parametrize('value', [None, 5, 0, -1, 2 ** 63 - 1, -2 ** 63], ids=repr)
def test_a_plain_whole_number_the_column_holds_or_no_rule_is_not_a_question_for_the_store(state, monkeypatch, value):
    """What every well-formed Signal carries costs no statement."""
    asked = _the_store_cannot_be_asked(state, monkeypatch, AssertionError('the store was asked'))
    assert state.apply_fill(an_open(max_hold_bars=value), 10) == 10
    assert asked == [] and stored_rule(state) == (None, value)


def test_a_close_never_asks_about_a_rule(state, monkeypatch, caplog):
    """A reducing intent carries no rule to record; what its payload holds in an entry's
    fields plays no part and costs nothing."""
    state.apply_fill(an_open(max_hold_bars=5), 10)
    epoch = state.open_position(OWNER, CONID)['ownership_epoch']
    closing = dict(intent_id='auto-9', strategy=OWNER, conid=CONID, kind='CLOSE',
                   payload=dict(ownership_epoch=epoch, max_hold_bars='abc', close_by_time='soon', reason='signal'))
    asked = _the_store_cannot_be_asked(state, monkeypatch, AssertionError('the store was asked'))
    with caplog.at_level(logging.ERROR, logger='auto_executor'):
        assert state.apply_fill(closing, 10) == 10
    assert asked == [] and errors(caplog) == [] and state.open_position(OWNER, CONID) is None
