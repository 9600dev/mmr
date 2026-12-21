"""The market-hours timeline kept on disk answers exactly what the calendars answer.

``mmr market-hours`` took 1.6 s and ``mmr verify`` paid the same for one row:
a second of it building exchange calendars to answer a question whose answer
changes a dozen times a day (found 2026-12-21). The answer for the present is
now read from a timeline worked out once (``trader.data.market_hours_timeline``).

The timeline is a second place the answer comes from, which is the shape that
goes wrong. What holds it: the stretches are LABELLED BY the direct
computation, and here the two are compared at every instant the timeline cuts
at, a second either side of each, and several hundred others - over a weekday,
a weekend and a clock change.
"""
from __future__ import annotations

import datetime as dt
import json
import random

import pytest

from trader.data import market_hours_timeline as timeline_cache
from trader.sdk import MMR

UTC = dt.timezone.utc
EXCHANGES = MMR._MARKET_CALENDARS
SESSIONS = MMR._MARKET_SESSION_CALENDARS

STARTS = {
    'a weekday, the US session open': dt.datetime(2026, 12, 21, 15, 24, 7, tzinfo=UTC),
    'a Friday evening, into the weekend': dt.datetime(2026, 12, 18, 21, 30, tzinfo=UTC),
    'the night the US clocks change': dt.datetime(2026, 10, 31, 20, 0, tzinfo=UTC),
    'Christmas Eve, an early close': dt.datetime(2026, 12, 24, 10, 0, tzinfo=UTC),
}


@pytest.fixture(scope='module')
def sdk():
    return object.__new__(MMR)


@pytest.fixture(scope='module', params=list(STARTS), ids=list(STARTS))
def built(request, sdk):
    start = STARTS[request.param]
    return start, sdk._market_hours_timeline(start)


def _instants(start, timeline):
    """Every instant the timeline cuts at, a second and a microsecond either
    side of each, and 250 others drawn across the horizon."""
    end = dt.datetime.fromisoformat(timeline['valid_until'])
    out = {start, end - dt.timedelta(microseconds=1)}
    for held in timeline['rows'].values():
        for begins, _label in held['stretches']:
            cut = dt.datetime.fromisoformat(begins)
            for delta in (dt.timedelta(0), dt.timedelta(seconds=1), -dt.timedelta(seconds=1),
                          dt.timedelta(microseconds=1), -dt.timedelta(microseconds=1), dt.timedelta(seconds=59)):
                out.add(cut + delta)
    draw = random.Random(20261221)
    span = (end - start).total_seconds()
    out.update(start + dt.timedelta(seconds=draw.uniform(0, span)) for _ in range(250))
    return sorted(t for t in out if start <= t < end)


def test_the_timeline_answers_what_the_calendars_answer_at_every_cut_and_between(built, sdk):
    start, timeline = built
    assert timeline_cache.usable(timeline, start, EXCHANGES, SESSIONS)

    instants = _instants(start, timeline)
    assert len(instants) > 250
    for instant in instants:
        kept = timeline_cache.rows_at(timeline, instant, EXCHANGES)
        assert kept is not None, f'declined at {instant.isoformat()}'
        assert kept == sdk._market_hours_direct(instant), instant.isoformat()


def test_no_stretch_is_left_unanswered_on_these_days(built):
    """Declining is allowed (it only costs speed); on ordinary days it should
    not happen, or the cache is not doing its job."""
    _start, timeline = built
    declined = [(name, begins) for name, held in timeline['rows'].items()
                for begins, label in held['stretches'] if label is None]
    assert declined == []


def test_every_exchange_changes_state_in_a_weekday_horizon(sdk):
    """The candidate instants are found: a weekday timeline is not one stretch."""
    timeline = sdk._market_hours_timeline(STARTS['a weekday, the US session open'])
    for name in ('NYSE', 'ASX', 'LSE', 'HKEX', 'TSE'):
        labels = {tuple(label) for _begins, label in timeline['rows'][name]['stretches']}
        assert {label[0] for label in labels} == {'OPEN', 'CLOSED'}, name


# --------------------------------------------------------------------------- when it is not used

def _a_timeline(sdk, start=STARTS['a weekday, the US session open']):
    return start, sdk._market_hours_timeline(start)


def test_a_timeline_is_usable_only_inside_its_horizon(sdk):
    start, timeline = _a_timeline(sdk)
    inside = start + dt.timedelta(hours=25, minutes=59)
    assert timeline_cache.usable(timeline, inside, EXCHANGES, SESSIONS)
    assert not timeline_cache.usable(timeline, start - dt.timedelta(seconds=1), EXCHANGES, SESSIONS)
    assert not timeline_cache.usable(timeline, start + timeline_cache.HORIZON, EXCHANGES, SESSIONS)


@pytest.mark.parametrize('damage', [
    lambda t: t.update(schema=timeline_cache.SCHEMA + 1),
    lambda t: t.update(versions={'exchange-calendars': '0.0', 'pandas-market-calendars': '0.0'}),
    lambda t: t.update(exchanges=t['exchanges'][:-1]),
    lambda t: t.update(session_calendars={}),
    lambda t: t.pop('built_at'),
    lambda t: t.update(valid_until='not a time'),
], ids=['another schema', 'other library versions', 'another list of exchanges', 'other session calendars',
        'no build time', 'an unreadable horizon'])
def test_a_timeline_that_is_not_this_one_is_not_used(sdk, damage):
    start, timeline = _a_timeline(sdk)
    damage(timeline)
    assert not timeline_cache.usable(timeline, start + dt.timedelta(hours=1), EXCHANGES, SESSIONS)


@pytest.mark.parametrize('not_a_timeline', [None, [], 'text', 7, {}])
def test_what_is_not_a_timeline_is_not_used(not_a_timeline):
    assert not timeline_cache.usable(not_a_timeline, dt.datetime.now(UTC), EXCHANGES, SESSIONS)


def test_a_stretch_whose_answers_differ_is_declined_and_only_that_one(sdk):
    start, timeline = _a_timeline(sdk)
    stretches = timeline['rows']['NYSE']['stretches']
    stretches[0][1] = None                                  # as build() records a stretch it could not label
    assert timeline_cache.rows_at(timeline, start, EXCHANGES) is None
    later = dt.datetime.fromisoformat(stretches[1][0]) + dt.timedelta(seconds=1)
    assert timeline_cache.rows_at(timeline, later, EXCHANGES) is not None


def test_build_declines_a_stretch_that_holds_a_change_it_did_not_cut_at():
    """The safety of the design: a calendar boundary missing from the
    candidates makes the stretch unanswerable, never wrong."""
    start = dt.datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
    flips_at = start + dt.timedelta(hours=3, minutes=17)

    class NoSchedule:
        schedule = None                                     # nothing to cut at but the start and midnight

    def row_at(code, name, region, instant):
        instant = instant.to_pydatetime() if hasattr(instant, 'to_pydatetime') else instant
        return {'exchange': name, 'region': region, 'status': 'OPEN' if instant < flips_at else 'CLOSED',
                'session': '', 'next_event': 'closes', 'next_event_time': ''}

    timeline = timeline_cache.build(start, [('X', 'Hidden', 'Nowhere')], {}, lambda code: NoSchedule(), row_at)

    first = timeline['rows']['Hidden']['stretches'][0]
    assert first[1] is None
    assert timeline_cache.rows_at(timeline, start + dt.timedelta(hours=1), [('X', 'Hidden', 'Nowhere')]) is None


# --------------------------------------------------------------------------- MMR.market_hours

@pytest.fixture
def cache_dir(tmp_path, monkeypatch):
    monkeypatch.setenv('MMR_CACHE_DIR', str(tmp_path))
    return tmp_path


def test_the_first_question_of_a_day_is_computed_and_leaves_a_timeline_the_next_one_reads(sdk, cache_dir, monkeypatch):
    first = sdk.market_hours()
    assert (cache_dir / 'market_hours_timeline.json').exists()

    def no_calendars(now):
        raise AssertionError('the calendars were asked although a usable timeline is on disk')
    monkeypatch.setattr(MMR, '_market_hours_direct', lambda self, now: no_calendars(now))

    second = sdk.market_hours()
    strip = lambda rows: [{k: v for k, v in row.items() if k != 'relative'} for row in rows]
    assert strip(second) == strip(first)
    assert [row['exchange'] for row in second] == [name for _code, name, _region in EXCHANGES]


def test_a_stated_instant_is_always_computed_and_writes_nothing(sdk, cache_dir):
    rows = sdk.market_hours(now=STARTS['a weekday, the US session open'])

    assert {row['exchange']: row['status'] for row in rows}['NYSE'] == 'OPEN'
    assert not (cache_dir / 'market_hours_timeline.json').exists()


@pytest.mark.parametrize('content', ['', 'not json', '[]', '{"schema": 1}'], ids=['empty', 'not json', 'a list',
                                                                                    'half a timeline'])
def test_a_file_that_is_no_timeline_is_replaced_and_the_answer_is_the_calendars(sdk, cache_dir, content):
    (cache_dir / 'market_hours_timeline.json').write_text(content)

    rows = sdk.market_hours()

    assert len(rows) == len(EXCHANGES)
    assert timeline_cache.usable(json.loads((cache_dir / 'market_hours_timeline.json').read_text()),
                                 dt.datetime.now(UTC), EXCHANGES, SESSIONS)


def test_a_cache_that_cannot_be_written_does_not_cost_the_answer(sdk, tmp_path, monkeypatch):
    blocked = tmp_path / 'a file where a directory is wanted'
    blocked.write_text('x')
    monkeypatch.setenv('MMR_CACHE_DIR', str(blocked))

    assert len(sdk.market_hours()) == len(EXCHANGES)


def test_an_instant_with_no_zone_is_refused_as_before(sdk):
    with pytest.raises(ValueError, match='timezone-aware'):
        sdk.market_hours(now=dt.datetime(2026, 12, 21, 15, 0))


@pytest.mark.parametrize('minutes, said', [(125, 'in 2h 5m'), (14, 'in 14m'), (60, 'in 1h 0m'), (0, 'in 0m')])
def test_the_relative_time_is_said_as_it_was(minutes, said):
    now = dt.datetime(2026, 12, 21, 15, 0, tzinfo=UTC)
    assert timeline_cache.relative_text(now + dt.timedelta(minutes=minutes), now) == said
    assert timeline_cache.relative_text(None, now) == ''
