"""What a fill records when its exit rule cannot be kept - and what the rule never touches.

HARM. A strategy's ``Signal`` can carry a time exit for the position it opens:
``max_hold_bars`` and ``close_by_time``. Nothing validates either before the
order is sent, and the owner decided (decision 8 of 2026-12-13) that nothing
will: "no order refused; when the rule cannot be stored at apply_fill store
none and log an ERROR ... The holding loses its time exit, keeps stop /
strategy SELL / mmr close". The reason is the system's first rule. An executor
ENTRY is, to the server, an EXIT when the account is short the instrument and
the executor did not see it (tests/test_executor_entry_over_unseen_short.py);
an entry refused or resized for what its Signal carries is that exit refused or
resized.

So the order goes out whatever rule it carries, and the place where the rule
can do harm is the RECORD - ``AutoExecState.apply_fill``, the one place a fill
becomes a holding the executor manages:

  * a rule the store refused made the statement raise inside the transaction
    that applies the fill. The broker held the shares, no holding recorded
    them, no stop was placed, and every later management pass raised behind it
    - for every other holding as well (BUG-08);
  * a ``close_by_time`` the readers of a holding cannot use was stored, and
    every later time-exit check for the holding raised; a text that is no time
    made the read of EVERY holding raise (BUG-40).

WHAT IS STATED.

  1. Whatever the two fields of an OPEN intent hold, its fill is applied: the
     holding has the shares, and the same broker observation applies nothing
     twice.
  2. What is recorded for each field is the rule AS GIVEN or NONE, and never
     anything else: none exactly where the rule cannot be kept. A rule that can
     be kept is never lost (its exit fires as the strategy asked), and one field
     does not cost the other.
  3. What is recorded never makes a later read of the holding, of all holdings,
     or a time-exit check against any bar raise.
  4. Through the executor: the orders of an entry - what is proposed, what is
     approved, the protective stop placed behind the fill - do not differ from
     those of the same Signal carrying no rule at all.

"As given" is said without the implementation's help. For ``max_hold_bars`` it
is the number a BIGINT column of a store of this file's own holds when the
value is bound into it (2.5 is 2, '5' is 5, True is 1 - what such a value was
recorded as before the decision, and so the exit it produces is unchanged), and
none where that store refuses the value. For ``close_by_time`` it is the time
of day ``datetime.time.fromisoformat`` reads from the text when that time has
no timezone, and none otherwise: a bar's time of day has none, and the two
cannot be compared.

ONE REGION IS NOT TRUE YET, and is stated by itself at the end as strict
xfails (found by statement 1 of this file, 2026-12-15). A bar count that the
store's binder cannot TYPE - a list that holds a mapping with an empty-text key
beside a mapping of another shape, ``[{'': 1}, {}]`` - makes the store raise
``duckdb.TypeMismatchException``, which ``AutoExecState._bigint_or_none`` does
not read as "this value cannot be kept" (it reads the conversion, out-of-range
and invalid-input errors so). For such a value the fill is not applied and
every pass raises: the state of BUG-08, for that value. Statements 1 to 3 are
therefore made for every value EXCEPT those this file's own store cannot type
(``the_store_cannot_type``), and the exception is the last section. No
strategy is known to return such a value; nothing here refuses the order.

NOT STATED HERE, on purpose. That such a Signal is refused before it becomes an
order (``test_signal_codec.py::TestTheExitRuleIsWellTyped``, three strict
xfails): the decision is that it is not. What a NaN probability is sized at
(BUG-21, ``test_signal_handoff_fields.py``): it stays, by the same decision.
A value that raises BEFORE an intent exists (a ``close_by_time`` with no
``isoformat``, a ``max_hold_bars`` the intent journal cannot serialise) places
nothing today and is outside this file.
"""
import datetime as dt
import json

import duckdb
import pandas as pd
import pytest
from hypothesis import HealthCheck, assume, example, given, settings, strategies as st

from test_intent_support import CONID, OWNER, SnapshotSDK, build_executor, make_work
from trader.strategy.auto_executor import AutoExecState, check_time_exit

UTC = dt.timezone.utc
INDIA = dt.timezone(dt.timedelta(hours=5, minutes=30))
BAR = pd.Timestamp('2026-07-06 10:39:00')

_SETTINGS = settings(max_examples=150, deadline=None,
                     suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])


# ---------------------------------------------------------------------------
# "As given", without the implementation
# ---------------------------------------------------------------------------

def bars_as_given(value):
    """The whole number of bars a BIGINT column holds for ``value``; None when
    the value is no rule or the store refuses it."""
    column = duckdb.connect(':memory:')
    try:
        column.execute('CREATE TABLE holding (max_hold_bars BIGINT)')
        column.execute('INSERT INTO holding VALUES (?)', [value])
        return column.execute('SELECT max_hold_bars FROM holding').fetchone()[0]
    except duckdb.Error:
        return None
    finally:
        column.close()


def the_store_cannot_type(value) -> bool:
    """The store's binder refuses the value with a type mismatch, before any conversion is
    tried: the one region in which statement 1 does not hold today (the last section)."""
    column = duckdb.connect(':memory:')
    try:
        column.execute('CREATE TABLE holding (max_hold_bars BIGINT)')
        column.execute('INSERT INTO holding VALUES (?)', [value])
    except duckdb.TypeMismatchException:
        return True
    except duckdb.Error:
        return False
    finally:
        column.close()
    return False


def time_as_given(value):
    """The time of day the text states, when it states one without a timezone."""
    if not isinstance(value, str):
        return None
    try:
        stated = dt.time.fromisoformat(value)
    except ValueError:
        return None
    return stated if stated.tzinfo is None else None


# ---------------------------------------------------------------------------
# What an intent's payload can hold in the two fields: it is stored as JSON
# ---------------------------------------------------------------------------

_times_of_day = st.times().map(lambda t: t.isoformat())
_texts = st.one_of(
    st.text(max_size=8),
    _times_of_day,
    _times_of_day.map(lambda text: text[:5]),
    st.times(timezones=st.sampled_from([UTC, INDIA, dt.timezone(dt.timedelta(hours=-5))])).map(lambda t: t.isoformat()),
    _times_of_day.map(lambda text: text + 'Z'),
    st.dates().map(lambda d: d.isoformat()),
    st.datetimes().map(lambda d: d.isoformat()),
    st.integers(-10, 10 ** 6).map(str),
    st.floats(allow_nan=False, allow_infinity=False, width=32).map(repr),
    st.sampled_from(['', ' ', ' 7 ', '1e3', '0x10', 'abc', 'true', 'nan', '24:00', '25:00', '15:45:60', '\ud800']),
)
_scalars = st.one_of(
    st.none(), st.booleans(), st.integers(), st.integers(-5, 500),
    st.sampled_from([2 ** 63 - 1, 2 ** 63, -2 ** 63, -2 ** 63 - 1, 10 ** 40]),
    st.floats(), _texts)
RULE_FIELD = st.recursive(
    _scalars,
    lambda inner: st.lists(inner, max_size=3) | st.dictionaries(st.text(max_size=3), inner, max_size=2),
    max_leaves=4)

# The rule a well-formed Signal carries: none, or a positive whole number of bars; none, or a wall-clock time.
WELL_FORMED_BARS = st.none() | st.integers(1, 10 ** 6)
WELL_FORMED_TIME = st.none() | _times_of_day

BARS = st.one_of(
    st.datetimes(min_value=dt.datetime(2020, 1, 1), max_value=dt.datetime(2030, 1, 1)).map(pd.Timestamp),
    st.datetimes(min_value=dt.datetime(2020, 1, 1), max_value=dt.datetime(2030, 1, 1),
                 timezones=st.sampled_from([UTC, INDIA])).map(pd.Timestamp),
    st.datetimes(min_value=dt.datetime(2020, 1, 1), max_value=dt.datetime(2030, 1, 1)),
)


@pytest.fixture
def state(tmp_path):
    return AutoExecState(str(tmp_path / 'exit_rule_record.duckdb'))


def _empty(state):
    for table in ('auto_exec_positions', 'auto_exec_fill_progress', 'auto_exec_cost_events'):
        state.db.execute(f'DELETE FROM {table}')


def an_open(intent_id, *, minute=0, **rule) -> dict:
    """An OPEN intent as the journal hands it back: the payload has been through JSON (a
    tuple is a list by then)."""
    payload = dict(bar_ts=(BAR + pd.Timedelta(minutes=minute)).isoformat(), quantity=10, proposal_id=7,
                   intent_created_at=1_780_000_000.0, **rule)
    return dict(intent_id=intent_id, strategy=OWNER, conid=CONID, kind='OPEN',
                payload=json.loads(json.dumps(payload)))


def _recorded(state):
    held = state.open_position(OWNER, CONID)
    return held['close_by_time'], held['max_hold_bars']


# ---------------------------------------------------------------------------
# 1. The fill is applied
# ---------------------------------------------------------------------------

@_SETTINGS
@example(bars=[20], close_by=None, stacked=False)                      # the tuple of a trailing comma (BUG-08)
@example(bars={'bars': 20}, close_by='15:45:00+00:00', stacked=True)
@example(bars=None, close_by='2026-07-06', stacked=False)              # a date: no holding could be read (BUG-40)
@example(bars='abc', close_by='soon', stacked=True)
@example(bars=float('nan'), close_by=None, stacked=False)
@example(bars=10 ** 40, close_by='\ud800', stacked=False)
@given(bars=RULE_FIELD, close_by=RULE_FIELD, stacked=st.booleans())
def test_a_fill_is_applied_whatever_exit_rule_its_intent_carries(state, bars, close_by, stacked):
    """A new holding, and an add to a holding that has a rule of its own."""
    assume(not the_store_cannot_type(bars))
    _empty(state)
    before = 0
    if stacked:
        assert state.apply_fill(an_open('auto-0', max_hold_bars=3, close_by_time='15:45:00'), 4) == 4
        before = 4
    intent = an_open('auto-1', minute=1, max_hold_bars=bars, close_by_time=close_by)

    assert state.apply_fill(intent, 6) == 6, 'the first six shares'
    assert state.apply_fill(intent, 10) == 4, 'the rest of the order'
    assert state.apply_fill(intent, 10) == 0, 'the same observation again applies nothing'

    held = state.open_position(OWNER, CONID)
    assert held is not None and held['quantity'] == before + 10
    assert held['entry_bar_ts'] == (BAR + pd.Timedelta(minutes=1)).to_pydatetime()


# ---------------------------------------------------------------------------
# 2. The rule as given, or none - and none only where it cannot be kept
# ---------------------------------------------------------------------------

@_SETTINGS
@example(bars=2.5, close_by='15:45', stacked=False)
@example(bars='5', close_by='', stacked=False)
@example(bars=True, close_by='00:00:00', stacked=True)                 # midnight is a time of day, not no rule
@example(bars=0, close_by='15:45:00Z', stacked=False)
@example(bars=[20], close_by='15:45:00', stacked=True)
@example(bars=7, close_by='15:45:00+05:30', stacked=True)
@given(bars=RULE_FIELD, close_by=RULE_FIELD, stacked=st.booleans())
def test_each_field_is_recorded_as_given_or_as_none(state, bars, close_by, stacked):
    """Field by field: one that cannot be kept does not cost the one beside it. For an add the
    add's rule replaces the stack's (latest BUY wins), a field that cannot be kept included -
    what an add that carries no rule does."""
    assume(not the_store_cannot_type(bars))
    _empty(state)
    if stacked:
        state.apply_fill(an_open('auto-0', max_hold_bars=3, close_by_time='15:45:00'), 4)

    state.apply_fill(an_open('auto-1', minute=1, max_hold_bars=bars, close_by_time=close_by), 10)

    recorded_time, recorded_bars = _recorded(state)
    assert recorded_time == time_as_given(close_by), f'close_by_time={close_by!r} was recorded as {recorded_time!r}'
    assert recorded_bars == bars_as_given(bars), f'max_hold_bars={bars!r} was recorded as {recorded_bars!r}'
    assert recorded_bars is None or type(recorded_bars) is int


@_SETTINGS
@given(bars=WELL_FORMED_BARS, close_by=WELL_FORMED_TIME, stacked=st.booleans())
def test_control_a_rule_that_can_be_kept_is_kept_and_its_exit_fires_when_asked(state, bars, close_by, stacked):
    """The control for everything above, said without ``bars_as_given``: the rule a well-formed
    Signal carries is recorded exactly, and it closes the holding at the bar it names and not
    before."""
    _empty(state)
    if stacked:
        state.apply_fill(an_open('auto-0', max_hold_bars=3, close_by_time='09:45:00'), 4)

    state.apply_fill(an_open('auto-1', minute=1, max_hold_bars=bars, close_by_time=close_by), 10)

    recorded_time, recorded_bars = _recorded(state)
    assert recorded_bars == bars and type(recorded_bars) is type(bars)
    assert recorded_time == (dt.time.fromisoformat(close_by) if close_by is not None else None)
    midnight = pd.Timestamp('2026-07-06 00:00:00')
    if bars is not None:
        assert check_time_exit(midnight, bars, None, recorded_bars) == f'max_hold_bars={bars}'
        assert check_time_exit(midnight, bars - 1, None, recorded_bars) is None
    if recorded_time is not None:
        at = pd.Timestamp(dt.datetime.combine(dt.date(2026, 7, 6), recorded_time))
        assert check_time_exit(at, 0, recorded_time, None) == f'close_by_time={recorded_time}'
        if recorded_time > dt.time(0, 0):
            assert check_time_exit(midnight, 0, recorded_time, None) is None


# ---------------------------------------------------------------------------
# 3. What is recorded can be read and compared, for this holding and for all
# ---------------------------------------------------------------------------

@_SETTINGS
@example(bars=[20], close_by='15:45:00+00:00', bar=pd.Timestamp('2026-07-06 15:45:00'), bars_held=3)
@example(bars=None, close_by='2026-07-06', bar=pd.Timestamp('2026-07-06 15:45:00', tz='UTC'), bars_held=0)
@example(bars='20', close_by='15:45:00-05:00', bar=dt.datetime(2026, 7, 6, 15, 45), bars_held=20)
@given(bars=RULE_FIELD, close_by=RULE_FIELD, bar=BARS, bars_held=st.integers(0, 500))
def test_what_is_recorded_never_makes_a_read_or_a_time_exit_check_raise(state, bars, close_by, bar, bars_held):
    """Both readers of a holding - the second walks EVERY holding, so one unreadable row was
    every strategy's problem - and the check the executor runs against each bar."""
    assume(not the_store_cannot_type(bars))
    _empty(state)
    state.apply_fill(an_open('auto-1', max_hold_bars=bars, close_by_time=close_by), 10)

    held = state.open_position(OWNER, CONID)
    (listed,), _checkpoints = state.ownership_snapshot([])
    assert (listed['close_by_time'], listed['max_hold_bars']) == (held['close_by_time'], held['max_hold_bars'])
    assert held['close_by_time'] is None or held['close_by_time'].tzinfo is None
    reason = check_time_exit(bar, bars_held, held['close_by_time'], held['max_hold_bars'])
    assert reason is None or reason.startswith(('max_hold_bars=', 'close_by_time='))


# ---------------------------------------------------------------------------
# 4. Through the executor: the entry's orders are those of a Signal with no rule
# ---------------------------------------------------------------------------

# What a strategy's Signal can carry in the two fields and still become an intent.
A_SIGNAL_CARRIES = {
    'a whole number of bars': dict(max_hold_bars=20),
    'a wall-clock time': dict(close_by_time=dt.time(15, 45)),
    'both, well formed': dict(max_hold_bars=20, close_by_time=dt.time(15, 45)),
    'the tuple of a trailing comma': dict(max_hold_bars=(20,)),
    'a list': dict(max_hold_bars=[20]),
    'a mapping': dict(max_hold_bars={'bars': 20}),
    'text that is a number': dict(max_hold_bars='20'),
    'text that is not': dict(max_hold_bars='abc'),
    'a fraction of a bar': dict(max_hold_bars=2.5),
    'True': dict(max_hold_bars=True),
    'no bars at all': dict(max_hold_bars=0),
    'a negative count': dict(max_hold_bars=-3),
    'a count that is not a number': dict(max_hold_bars=float('nan')),
    'a count no column holds': dict(max_hold_bars=2 ** 70),
    'a time that states UTC': dict(close_by_time=dt.time(15, 45, tzinfo=UTC)),
    'a time that states another offset': dict(close_by_time=dt.time(15, 45, tzinfo=INDIA)),
    'a date': dict(close_by_time=dt.date(2026, 7, 6)),
    'a date and time': dict(close_by_time=dt.datetime(2026, 7, 6, 15, 45)),
    'neither field can be kept': dict(max_hold_bars=(20,), close_by_time=dt.time(15, 45, tzinfo=UTC)),
    'a bar count beside a time that cannot be kept': dict(max_hold_bars=5, close_by_time=dt.time(15, 45, tzinfo=UTC)),
}
# How the entry is sized: a stated quantity, or by the Signal's confidence (the proposal carries none).
SIZED = {'a stated quantity': 10, 'sized by confidence': 0}


def _without_the_intent(call: dict) -> dict:
    """A request without the id of the intent it was made for (unique to each executor)."""
    call = dict(call)
    call.pop('client_intent_id', None)
    if 'metadata' in call:
        call['metadata'] = {key: value for key, value in call['metadata'].items() if key != 'client_intent_id'}
    return call


def _the_entry(tmp_path, monkeypatch, name, quantity, rule):
    """Everything the executor asks the trader for when the Signal arrives and its order fills,
    and the holding it then has."""
    sdk = SnapshotSDK()
    executor, _path = build_executor(tmp_path, sdk, monkeypatch, name=name)
    try:
        executor._process_signal(make_work(quantity=quantity, **rule))
        asked = dict(proposed=[_without_the_intent(call) for call in sdk.propose_calls],
                     approved=list(sdk.approve_calls),
                     protective=[_without_the_intent(call) for call in sdk.protective_calls],
                     cancelled=list(sdk.cancel_calls),
                     at_the_broker=dict(sdk.broker))
        decided = executor.state.db.execute(
            'SELECT action, decision, reason FROM auto_exec_bar_log ORDER BY created', fetch='all')
        return asked, decided, executor.state.open_position(OWNER, CONID), executor.intents.all(kind='OPEN')
    finally:
        executor.intents.journal.close()


@pytest.mark.parametrize('sized', sorted(SIZED))
@pytest.mark.parametrize('carried', sorted(A_SIGNAL_CARRIES))
def test_the_orders_of_an_entry_do_not_depend_on_the_exit_rule_its_signal_carries(
        tmp_path, monkeypatch, carried, sized):
    """Not refused, not resized, not delayed, and protected the same: beside the same Signal
    with no rule, the proposal, the approval and the stop behind the fill are identical, and
    the holding has the same shares."""
    rule = A_SIGNAL_CARRIES[carried]
    plain, plainly_decided, plain_holding, _ = _the_entry(tmp_path, monkeypatch, 'no-rule', SIZED[sized], {})
    assert [call['action'] for call in plain['proposed']] == ['BUY'] and len(plain['approved']) == 1
    assert [call['action'] for call in plain['protective']] == ['SELL'], 'the control places its stop'

    asked, decided, holding, (opening,) = _the_entry(tmp_path, monkeypatch, 'with-the-rule', SIZED[sized], rule)

    assert asked == plain
    assert decided == plainly_decided
    assert opening['status'] == 'FILLED'
    assert holding is not None and holding['quantity'] == plain_holding['quantity']
    assert holding['protective_order_id'] == plain_holding['protective_order_id'] is not None
    assert holding['close_by_time'] == time_as_given(opening['payload']['close_by_time'])
    assert holding['max_hold_bars'] == bars_as_given(opening['payload']['max_hold_bars'])


def test_control_the_table_holds_rules_that_are_kept_and_rules_that_are_not(tmp_path, monkeypatch):
    """So that the test above is not about one kind only: of the rules in the table, some are
    recorded and some are recorded as none - and the entry was the same for all of them."""
    kept, dropped = [], []
    for index, (carried, rule) in enumerate(sorted(A_SIGNAL_CARRIES.items())):
        _asked, _decided, holding, _opening = _the_entry(tmp_path, monkeypatch, f'rule-{index}', 10, rule)
        (kept if (holding['close_by_time'], holding['max_hold_bars']) != (None, None) else dropped).append(carried)
    assert 'both, well formed' in kept and 'text that is a number' in kept and 'no bars at all' in kept
    assert 'a bar count beside a time that cannot be kept' in kept, 'one field does not cost the other'
    assert {'the tuple of a trailing comma', 'a mapping', 'a time that states UTC', 'a date',
            'neither field can be kept', 'a count that is not a number'} <= set(dropped)


# ---------------------------------------------------------------------------
# The region in which statement 1 is not true yet
# ---------------------------------------------------------------------------

_NOT_APPLIED = (
    "found by this file 2026-12-15, not decided: a max_hold_bars the store's binder cannot type "
    "([{'': 1}, {}]) raises duckdb.TypeMismatchException, which AutoExecState._bigint_or_none does not read as "
    "'cannot be kept'; apply_fill raises on every pass and the fill is never applied (the state of BUG-08, "
    "for that value)")

_a_mapping = st.dictionaries(st.sampled_from(['', 'bars', 'b']), st.none() | st.integers(0, 50), max_size=2)
UNTYPEABLE_BARS = st.one_of(
    st.lists(_a_mapping, min_size=2, max_size=3),
    st.lists(_a_mapping, min_size=2, max_size=3).map(lambda mappings: {'bars': mappings}),
    st.lists(_a_mapping, min_size=2, max_size=2).map(lambda mappings: [[mapping] for mapping in mappings]),
).filter(the_store_cannot_type)


def test_control_the_region_is_the_one_described():
    assert the_store_cannot_type([{'': 1}, {}]) and the_store_cannot_type({'bars': [{'': 1}, {'': 1, 'b': 2}]})
    for typed in (None, 20, '20', 'abc', 2.5, [20], {'bars': 20}, [{'bars': 20}, {}], [{'': 1}], {'': 1},
                  float('nan'), 10 ** 40, '\ud800'):
        assert not the_store_cannot_type(typed), typed


@pytest.mark.xfail(strict=True, reason=_NOT_APPLIED)
@settings(max_examples=40, deadline=None, suppress_health_check=list(HealthCheck))
@example(bars=[{'': 1}, {}], close_by='15:45:00', stacked=False)
@given(bars=UNTYPEABLE_BARS, close_by=WELL_FORMED_TIME, stacked=st.booleans())
def test_a_fill_is_applied_when_the_store_cannot_type_the_bar_count(state, bars, close_by, stacked):
    """Statements 1 and 2 for the region: the fill is applied, the bar count is recorded as
    none, and the time of day beside it is kept."""
    _empty(state)
    before = 0
    if stacked:
        assert state.apply_fill(an_open('auto-0', max_hold_bars=3, close_by_time='09:45:00'), 4) == 4
        before = 4

    assert state.apply_fill(an_open('auto-1', minute=1, max_hold_bars=bars, close_by_time=close_by), 10) == 10

    assert state.open_position(OWNER, CONID)['quantity'] == before + 10
    assert _recorded(state) == (time_as_given(close_by), None)


@pytest.mark.xfail(strict=True, reason=_NOT_APPLIED)
def test_the_entry_of_a_signal_whose_bar_count_the_store_cannot_type_is_recorded_and_protected(tmp_path, monkeypatch):
    """Statement 4 for the region. The ORDER is the same today (the test below); what fails is
    everything behind the fill: no holding, no stop."""
    plain, plainly_decided, plain_holding, _ = _the_entry(tmp_path, monkeypatch, 'no-rule', 10, {})
    try:
        asked, decided, holding, _opening = _the_entry(
            tmp_path, monkeypatch, 'with-the-rule', 10, dict(max_hold_bars=[{'': 1}, {}]))
    except duckdb.Error as raised:
        pytest.fail(f'the pass behind the fill raised {type(raised).__name__}')
    assert asked == plain and decided == plainly_decided
    assert holding is not None and holding['quantity'] == plain_holding['quantity']


def test_TODAY_the_order_of_such_an_entry_is_sent_all_the_same(tmp_path, monkeypatch):
    """What does hold in the region, so that the two xfails above are not read as a refusal:
    the entry is proposed and approved exactly as the rule-less one, and the broker has the
    shares. Nothing is refused or resized for what the Signal carries."""
    plain, _decided, _holding, _ = _the_entry(tmp_path, monkeypatch, 'no-rule', 10, {})
    sdk = SnapshotSDK()
    executor, _path = build_executor(tmp_path, sdk, monkeypatch, name='untyped')
    try:
        try:
            executor._process_signal(make_work(quantity=10, max_hold_bars=[{'': 1}, {}]))
        except duckdb.Error:
            pass                                        # the pass behind the fill: the xfails above
        assert [_without_the_intent(call) for call in sdk.propose_calls] == plain['proposed']
        assert sdk.approve_calls == plain['approved'] and sdk.broker == plain['at_the_broker']
    finally:
        executor.intents.journal.close()
