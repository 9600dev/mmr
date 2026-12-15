"""The time zone of a close-by time is not dropped without a word (unit C43, BUG-321).

A strategy can write its flatten-by-time rule as a time of day that NAMES a zone
(``dt.time(15, 45, tzinfo=ZoneInfo('America/New_York'))``). A time of day has no date, a
named zone has no offset without one, and ``isoformat()`` therefore writes ``15:45:00`` -
the zone is gone, in the strategy's own process (``signal_codec.signal_to_wire``) and in the
executor (``AutoExecutor._execute_open``) alike. The rule is stored and compared on the
strategy's SESSION clock: 15:45 New York on a strategy whose session zone is Sydney fires
at 15:45 Sydney time, fourteen hours away, and until this unit nothing said so.

What the rule SHOULD mean is the owner's (decision 175, BUG-320) and is not touched: the
order is placed and the rule is stored exactly as before. New is one line per strategy,
instrument and value naming the time, the zone it carried and the session zone it is read
in - at ERROR when the two give different instants on the bar's day (or cannot be
compared), at WARNING when they are the same instant.

A time that states a fixed UTC offset is not this case: its text keeps the offset, the
holding's record drops the rule and says so (unit D71), and this unit adds nothing to that.
"""
import datetime as dt
import logging
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import dateutil.tz
import pandas as pd
import pytest
import pytz

import trader.strategy.callback_worker as callback_worker
from test_auto_executor import (  # noqa: F401  (fixtures: the real SDK, proposal store, RPC handlers and Trader)
    AWARE_TS, TS, native_protection_owner, native_submit_owner)
from test_close_by_time_note_empty import FRAME, _signal, answer, said_by, spawn  # noqa: F401  (spawn: a fixture)
from test_exit_rule_record_exits_at_the_broker import _at, a_strategy_holding_with_its_stop, at_the_broker
from trader.objects import Action, BarSize
from trader.strategy.callback_worker import _result_response
from trader.strategy.signal_handoff import build_signal_work
from trader.trading.signal_codec import close_by_time_note
from trader.trading.strategy import StrategyState

NEW_YORK, SYDNEY, TORONTO, BOGOTA = (ZoneInfo(name) for name in (
    'America/New_York', 'Australia/Sydney', 'America/Toronto', 'America/Bogota'))
NEW_YORK_1545 = dt.time(15, 45, tzinfo=NEW_YORK)

# The fixture's bar (2026-07-06 10:39 UTC) on two session clocks.
SYDNEY_BAR = AWARE_TS.tz_convert('Australia/Sydney')          # 20:39 on 2026-07-06
NEW_YORK_BAR = AWARE_TS.tz_convert('America/New_York')        # 06:39 on 2026-07-06

READ_IN_SYDNEY = ('close_by_time=15:45:00 carried the time zone America/New_York, which is dropped: the time exit '
                  'is read on the session clock (Australia/Sydney), 14h00 earlier than the instant the strategy '
                  'named on 2026-07-06')
READ_IN_NEW_YORK = ('close_by_time=15:45:00 carried the time zone America/New_York, which is dropped: the time '
                    'exit is read on the session clock (America/New_York), the same instant on 2026-07-06')


# ---------------------------------------------------------------------------
# The rule itself
# ---------------------------------------------------------------------------

def test_a_named_zone_read_on_another_session_clock_is_an_error_naming_both_and_the_distance():
    assert close_by_time_note(NEW_YORK_1545, SYDNEY_BAR) == {
        'level': 'ERROR', 'value': '15:45:00 America/New_York', 'text': READ_IN_SYDNEY}


def test_a_named_zone_read_on_its_own_session_clock_is_a_warning():
    assert close_by_time_note(NEW_YORK_1545, NEW_YORK_BAR) == {
        'level': 'WARNING', 'value': '15:45:00 America/New_York', 'text': READ_IN_NEW_YORK}


def test_two_zones_that_keep_the_same_clock_on_that_day_are_the_same_instant():
    assert close_by_time_note(dt.time(15, 45, tzinfo=TORONTO), NEW_YORK_BAR)['level'] == 'WARNING'


def test_the_same_pair_of_zones_is_judged_on_the_day_of_the_bar():
    """Bogota keeps UTC-5 all year: the same instant as New York in January, an hour away in July."""
    zoned = dt.time(15, 45, tzinfo=BOGOTA)
    winter = pd.Timestamp('2026-01-06 15:00', tz='America/New_York')
    assert close_by_time_note(zoned, winter)['level'] == 'WARNING'
    summer = close_by_time_note(zoned, NEW_YORK_BAR)
    assert summer['level'] == 'ERROR' and '1h00 earlier than the instant the strategy named on 2026-07-06' in summer['text']


def test_a_session_clock_behind_the_named_zone_reads_the_time_later():
    note = close_by_time_note(dt.time(15, 45, tzinfo=SYDNEY), NEW_YORK_BAR)
    assert note['level'] == 'ERROR' and '14h00 later than the instant the strategy named' in note['text']


@pytest.mark.parametrize('zone', [pytz.timezone('America/New_York'), dateutil.tz.gettz('America/New_York')],
                         ids=['pytz', 'dateutil'])
def test_a_named_zone_of_another_library_is_dropped_the_same_way_and_is_named(zone):
    zoned = dt.time(15, 45, tzinfo=zone)
    assert zoned.isoformat() == '15:45:00', 'the premise: its text has no zone'
    assert close_by_time_note(zoned, SYDNEY_BAR)['level'] == 'ERROR'
    assert close_by_time_note(zoned, NEW_YORK_BAR)['level'] == 'WARNING'
    assert 'New_York' in close_by_time_note(zoned, SYDNEY_BAR)['text']


@pytest.mark.parametrize('bar', [None, TS, 'not a bar'], ids=['no bar', 'a bar without a zone', 'text'])
def test_when_the_two_cannot_be_compared_it_is_an_error_and_says_so(bar):
    note = close_by_time_note(NEW_YORK_1545, bar)
    assert note['level'] == 'ERROR'
    assert note['text'] == ('close_by_time=15:45:00 carried the time zone America/New_York, which is dropped: the '
                            'time exit is read on the clock of its bars, which states no zone; whether that is the '
                            'instant the strategy named could not be established')


def test_a_zone_that_cannot_place_the_time_on_that_day_is_an_error_not_an_exception():
    class Refuses(dt.tzinfo):
        def utcoffset(self, moment):
            if moment is None:
                return None
            raise ValueError('ambiguous')

        def __str__(self):
            return 'Refuses/Zone'
    note = close_by_time_note(dt.time(15, 45, tzinfo=Refuses()), SYDNEY_BAR)
    assert note['level'] == 'ERROR' and note['text'].endswith('could not be established')


def test_a_session_clock_that_gives_no_offset_for_that_day_is_an_error_not_a_guess():
    class NoOffset(dt.tzinfo):
        def utcoffset(self, moment):
            return None

        def __str__(self):
            return 'No/Offset'
    bar = dt.datetime(2026, 7, 6, 20, 39, tzinfo=NoOffset())
    note = close_by_time_note(NEW_YORK_1545, bar)
    assert note['level'] == 'ERROR'
    assert note['text'] == ('close_by_time=15:45:00 carried the time zone America/New_York, which is dropped: the '
                            'time exit is read on the session clock (No/Offset); whether that is the instant the '
                            'strategy named could not be established')


@pytest.mark.parametrize('value', [dt.time(15, 45, tzinfo=dt.timezone.utc),
                                   dt.time(15, 45, tzinfo=dt.timezone(dt.timedelta(hours=-5)))],
                         ids=['UTC', 'a fixed offset'])
def test_a_time_that_states_a_fixed_offset_is_not_this_case(value):
    """Its text keeps the offset; the holding's record drops the rule with its own ERROR (D71)."""
    assert value.isoformat() != '15:45:00'
    assert close_by_time_note(value, SYDNEY_BAR) is None


# ---------------------------------------------------------------------------
# In-process: the executor
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('bar, level, line', [
    (SYDNEY_BAR, 'ERROR', READ_IN_SYDNEY),
    (NEW_YORK_BAR, 'WARNING', READ_IN_NEW_YORK),
], ids=['a Sydney session', "the zone's own session"])
def test_in_process_the_order_is_placed_the_rule_is_stored_as_before_and_one_line_names_both_zones(
        native_protection_owner, monkeypatch, caplog, bar, level, line):
    ctx = native_protection_owner
    conid = ctx.contract.conId
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        held = a_strategy_holding_with_its_stop(ctx, monkeypatch, dict(close_by_time=NEW_YORK_1545, bar_ts=bar))
        # a second entry by the same strategy with the same rule (as a pyramid add would): no second line
        ctx.manager._say_exit_rule_note(ctx.work(close_by_time=NEW_YORK_1545, bar_ts=bar + pd.Timedelta(minutes=1)))

    # as before: the order, the stop, and the rule - stored without its zone, read on the session clock
    assert at_the_broker(ctx) == [(1, 'BUY', 'MKT', 4.0, 'opening', 'Filled'),
                                  (2, 'SELL', 'STP', 4.0, 'exit', 'Submitted')]
    assert held['close_by_time'] == dt.time(15, 45)
    opening, = ctx.manager.intents.all(strategy=ctx.owner, conid=conid, kind='OPEN')
    assert opening['payload']['close_by_time'] == '15:45:00'
    assert opening['payload']['session_tz'] == str(bar.tzinfo)
    # new
    assert said_by(caplog, 'auto_executor') == [
        (level, f'auto-executor: {ctx.owner} conId {conid}: {line} (once for this value)')]


def test_in_process_a_warning_does_not_use_up_the_error_for_the_same_value(native_protection_owner, caplog):
    """The level is part of what is said once: the same rule read on another clock is news."""
    ctx = native_protection_owner
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        ctx.manager._say_exit_rule_note(ctx.work(close_by_time=NEW_YORK_1545, bar_ts=NEW_YORK_BAR))
        ctx.manager._say_exit_rule_note(ctx.work(close_by_time=NEW_YORK_1545, bar_ts=SYDNEY_BAR))
        ctx.manager._say_exit_rule_note(ctx.work(close_by_time=NEW_YORK_1545, bar_ts=SYDNEY_BAR))
    assert [said for said, _text in said_by(caplog, 'auto_executor')] == ['WARNING', 'ERROR']


# ---------------------------------------------------------------------------
# The strategy's process
# ---------------------------------------------------------------------------

def test_the_child_puts_the_note_beside_a_signal_whose_text_has_lost_the_zone():
    signal = _signal(close_by_time=NEW_YORK_1545)
    response = _result_response(signal, FRAME, {'SESSION_TZ': 'Australia/Sydney'})
    assert response['signal'] == callback_worker._signal_dict(signal)
    assert response['signal']['close_by_time'] == '15:45:00'
    # the bar of FRAME is 2026-09-08 16:00 UTC: already the 9th in Sydney
    assert response['note'] == {
        'level': 'ERROR', 'value': '15:45:00 America/New_York',
        'text': READ_IN_SYDNEY.replace('2026-07-06', '2026-09-09')}


def test_the_child_judges_the_session_zone_as_the_hand_off_does_new_york_when_none_is_set():
    response = _result_response(_signal(close_by_time=NEW_YORK_1545), FRAME, {})
    assert response['note']['level'] == 'WARNING'
    assert response['note']['text'] == READ_IN_NEW_YORK.replace('2026-07-06', '2026-09-08')


def test_a_sell_and_a_fixed_offset_get_no_note_beside_them():
    for signal in (_signal(action=Action.SELL, close_by_time=NEW_YORK_1545),
                   _signal(close_by_time=dt.time(15, 45, tzinfo=dt.timezone.utc))):
        assert set(_result_response(signal, FRAME, {'SESSION_TZ': 'Australia/Sydney'})) == {'kind', 'signal'}


_ZONED_BUY = ("Signal(self.name, Action.BUY, 0.6, 0.4, quantity=4, "
              "close_by_time=dt.time(15, 45, tzinfo=ZoneInfo('America/New_York')))")
_TAIL = " (said by the strategy's process, where the value was whole; once for this value)"


@pytest.mark.timeout(300)
@pytest.mark.parametrize('params, level, line', [
    ({'SESSION_TZ': 'Australia/Sydney'}, 'ERROR', READ_IN_SYDNEY.replace('2026-07-06', '2026-09-09')),
    ({}, 'WARNING', READ_IN_NEW_YORK.replace('2026-07-06', '2026-09-08')),
], ids=['a Sydney session', "the zone's own session"])
def test_through_a_real_worker_the_signal_arrives_as_before_and_one_line_names_both_zones(
        spawn, native_protection_owner, monkeypatch, caplog, params, level, line):
    ctx = native_protection_owner
    worker = spawn(params, _ZONED_BUY)
    with caplog.at_level(logging.WARNING):
        for bar in range(3):
            delivered = answer(worker, 0, minute=bar)
            # as before: the time arrives without its zone
            assert delivered.close_by_time == dt.time(15, 45) and delivered.close_by_time.tzinfo is None
        assert said_by(caplog, 'strategy_runtime') == [(level, f'strategy Isolated conId 123: {line}{_TAIL}')]

        # ... and the entry is placed, the rule stored as before, through the real hand-off and stack
        deployment = SimpleNamespace(params=dict(params), auto_execute=True, paper_only=False, pyramid_max_adds=0,
                                     trade_amount=0.0, manifest_allowed_conids=None, manifest_direction=None,
                                     manifest_max_opens_per_day=None, manifest_max_opens_per_hour=None,
                                     deployment_generation='')
        work = build_signal_work(delivered, deployment, StrategyState.RUNNING, ctx.contract.conId, AWARE_TS,
                                 name=ctx.owner, bar_size=BarSize.Mins1)
        _at(ctx, monkeypatch, TS)
        ctx.manager._process_signal(work)
        opening, = ctx.server.placed
        ctx.fill(opening)
        for _pass in range(3):
            ctx.manager.manage_positions()
    assert at_the_broker(ctx) == [(1, 'BUY', 'MKT', 4.0, 'opening', 'Filled'),
                                  (2, 'SELL', 'STP', 4.0, 'exit', 'Submitted')]
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['close_by_time'] == dt.time(15, 45)
    assert len(said_by(caplog, 'strategy_runtime')) == 1 and said_by(caplog, 'auto_executor') == []
