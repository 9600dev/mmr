"""Where the executor's stop gets its price increment, and when it reads it (decision 34, BUG-111).

``protective_stop_plan`` takes the instrument's price increment as an argument
(tests/invariants/test_protective_stop.py holds what it does with one). This
file holds the executor's half, against a real ``AutoExecutor``:

* the increment is ``minTick`` of the catalogue row of the holding's conId, and
  only when that reads as a finite number above a cent. No row, no value, text,
  zero, a negative, NaN, a cent, anything finer, a lookup that raises: None -
  the cent grid, exactly as before - and never an exception;
* NOTHING is remembered. The row is read each time a stop is about to be
  placed, so a row that changes, or one that was missing and returns, prices
  the next stop;
* it is read where a stop is about to be PLACED and nowhere else: a management
  pass that places nothing makes no catalogue lookup (a lookup is a request to
  trader_service, and a miss is a WARNING there - once a second per holding);
* a stop that is already working is never re-priced; a stop re-placed after an
  add is priced on the grid;
* an entry at or under one increment gets no stop and one WARNING that names
  the increment (a cent price the exchange does not have is no longer sent);
* the 'protective stop placed' line names the grid when it is not the cent,
  and is the line it always was when it is.

That none of this changes what an exit does is tests/test_executor_stop_tick_exits.py.
"""
import logging
from decimal import Decimal

import numpy as np
import pytest

from executor_model_broker import ALPHA, BRAVO, ExecutorHarness
from test_intent_support import CONID, OWNER, SnapshotSDK, build_executor, make_work


def _executor(tmp_path, monkeypatch, *, entry=100.0, percent='8'):
    sdk = SnapshotSDK()
    sdk.avg_cost = entry
    executor, _path = build_executor(tmp_path, sdk, monkeypatch, protective_pct=percent)
    return executor, sdk


def _answering_the_increment_lookup(executor, sdk, answer):
    """From now on the catalogue answers the lookup ``_stop_increment`` makes
    with ``answer()``, and every other lookup as it did."""
    increment, resolve, inside = executor._stop_increment, sdk.resolve, []

    def within(conid):
        inside.append(conid)
        try:
            return increment(conid)
        finally:
            inside.pop()

    executor._stop_increment = within
    sdk.resolve = lambda symbol, **hints: answer() if inside else resolve(symbol, **hints)


def _counting_lookups(sdk):
    """Every catalogue lookup by conId from now on (what ``_stop_increment`` and
    the first half of the executor's round trip ask)."""
    lookups, resolve = [], sdk.resolve

    def counted(symbol, **hints):
        if type(symbol) is int:
            lookups.append((symbol, hints))
        return resolve(symbol, **hints)

    sdk.resolve = counted
    return lookups


# ---------------------------------------------------------------------------
# What reads as an increment
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('stated, expected', [
    (None, None), ('', None), ('x', None), ('0.05', None), (0, None), (0.0, None), (-1, None),
    (-0.25, None), (float('nan'), None), (float('inf'), None), (float('-inf'), None), (0.0001, None),
    (0.001, None), (0.005, None), (0.01, None), (Decimal('0.01'), None), (True, None), (False, None),
    ([], None), ({}, None),
    (0.05, 0.05), (0.25, 0.25), (5, 5.0), (0.1, 0.1), (0.02, 0.02), (0.125, 0.125),
    (Decimal('0.05'), 0.05), (np.float64(0.25), 0.25), (np.float32(0.5), 0.5), (np.int64(5), 5.0),
], ids=repr)
def test_the_increment_is_the_rows_min_tick_when_that_is_a_finite_number_above_a_cent(
        tmp_path, monkeypatch, stated, expected):
    executor, sdk = _executor(tmp_path, monkeypatch)
    assert not hasattr(sdk.secdef, 'minTick') and executor._stop_increment(CONID) is None    # a row without one
    sdk.secdef.minTick = stated
    assert executor._stop_increment(CONID) == expected
    assert type(executor._stop_increment(CONID)) in (float, type(None))
    sdk.secdef.minTick = object()                                                             # not a number at all
    assert executor._stop_increment(CONID) is None


def test_no_row_and_a_lookup_that_raises_are_the_cent_grid_and_never_an_exception(tmp_path, monkeypatch):
    executor, sdk = _executor(tmp_path, monkeypatch)
    holding = {'quantity': 7.0, 'avg_cost': 5001.25}
    broker = {'positions_complete': True, 'positions': [{'conId': CONID, 'position': 7.0, 'avgCost': 5001.25}]}
    sdk.secdef.minTick = 0.25
    assert executor._protective_plan(CONID, holding, broker).stop_price == 4601.0, 'premise: the row is read'

    sdk.resolve = lambda symbol, **hints: []                                # no row
    assert executor._stop_increment(CONID) is None
    assert executor._protective_plan(CONID, holding, broker).stop_price == 4601.15

    for answer in (None, 7, [None], [object()]):                            # an answer that is not rows
        sdk.resolve = lambda symbol, _answer=answer, **hints: _answer
        assert executor._stop_increment(CONID) is None
        assert executor._protective_plan(CONID, holding, broker).stop_price == 4601.15

    def raises(symbol, **hints):
        raise ConnectionError('trader service did not answer')

    sdk.resolve = raises                                                    # a lookup that fails
    assert executor._stop_increment(CONID) is None
    assert executor._protective_plan(CONID, holding, broker).stop_price == 4601.15
    assert executor._stop_increment('not a conId') is None
    executor._get_sdk = raises                                              # no SDK at all
    assert executor._stop_increment(CONID) is None


# ---------------------------------------------------------------------------
# Nothing is remembered
# ---------------------------------------------------------------------------

def test_two_plans_under_one_conid_are_each_priced_on_the_increment_the_row_states_then(tmp_path, monkeypatch):
    """The shape of the spec's own planner (tests/invariants/test_stop_price_tick.py):
    one executor, one conId, the row's ``minTick`` changed between two plans."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    holding = {'quantity': 7.0, 'avg_cost': 123.40}
    broker = {'positions_complete': True, 'positions': [{'conId': CONID, 'position': 7.0, 'avgCost': 123.40}]}
    prices = []
    for tick in (0.1, 0.25, 0.01, 5, None, 0.1):
        sdk.secdef.minTick = tick
        prices.append(executor._protective_plan(CONID, holding, broker).stop_price)
    assert prices == [113.5, 113.5, 113.52, 110.0, 113.52, 113.5]
    # Told the increment, the plan reads no row; told None, it is the cent grid.
    lookups = _counting_lookups(sdk)
    assert executor._protective_plan(CONID, holding, broker, tick=None).stop_price == 113.52
    assert executor._protective_plan(CONID, holding, broker, tick=0.25).stop_price == 113.5
    assert lookups == []
    # ...and a plan there is nothing to make (the broker does not list the position) reads none either.
    assert executor._protective_plan(CONID, holding, {'positions_complete': True, 'positions': []}) is None
    assert executor._protective_plan(CONID, holding, {'positions_complete': False, 'positions': None}) is None
    assert lookups == []


def test_a_row_that_returns_after_a_start_prices_the_next_stop(tmp_path, monkeypatch):
    """"No row" is not remembered either: the catalogue of a service that has
    just started can be without a holding's row for a moment."""
    executor, sdk = _executor(tmp_path, monkeypatch, entry=5001.25)
    row, sdk.secdef.minTick = sdk.resolve, 0.25
    _answering_the_increment_lookup(executor, sdk, lambda: [])              # no row, for the increment only
    executor._process_signal(make_work(quantity=7))
    first, = sdk.protective_calls
    assert first['aux_price'] == 4601.15, 'no row for the increment: the cent grid, and the stop IS placed'

    sdk.resolve = row                                                       # the row is back
    sdk.cancel(next(iter(sdk.active_stops)))                                # the broker ended that stop
    for _ in range(3):
        executor._snapshot_cache = None
        executor.manage_positions()
    _first, second = sdk.protective_calls
    assert second['aux_price'] == 4601.0
    assert {key: value for key, value in second.items() if key not in ('aux_price', 'client_intent_id')} \
        == {key: value for key, value in first.items() if key not in ('aux_price', 'client_intent_id')}


def test_a_lookup_that_fails_does_not_stop_the_stop(tmp_path, monkeypatch):
    executor, sdk = _executor(tmp_path, monkeypatch, entry=5001.25)
    sdk.secdef.minTick = 0.25
    asked = []

    def fails():
        asked.append('the increment')
        raise TimeoutError('resolve_symbol timed out')

    _answering_the_increment_lookup(executor, sdk, fails)
    executor._process_signal(make_work(quantity=7))
    assert asked == ['the increment'], 'premise: the lookup was made, once, and it failed'
    stop, = sdk.protective_calls
    assert (stop['action'], stop['order_type'], stop['quantity'], stop['aux_price']) == ('SELL', 'STP', 7.0, 4601.15)
    assert executor.state.open_position(OWNER, CONID)['protective_order_id'] == 900


# ---------------------------------------------------------------------------
# When the row is read
# ---------------------------------------------------------------------------

def test_placing_a_stop_reads_the_row_once_and_a_pass_that_places_nothing_reads_none(tmp_path, monkeypatch):
    executor, sdk = _executor(tmp_path, monkeypatch, entry=123.40)
    sdk.secdef.minTick = 0.1
    lookups = _counting_lookups(sdk)
    executor._process_signal(make_work(quantity=7))
    stop, = sdk.protective_calls
    assert stop['aux_price'] == 113.5
    placing = len(lookups)
    for _ in range(5):
        executor._snapshot_cache = None
        executor.manage_positions()
    assert len(sdk.protective_calls) == 1 and sdk.cancel_calls == []
    assert len(lookups) == placing, 'a management pass beside a working stop asked the catalogue'


def test_a_management_pass_over_several_holdings_with_working_stops_makes_no_catalogue_lookup():
    with ExecutorHarness() as harness:
        broker = harness.broker
        for strategy in ('orb_alpha', 'vwap_bravo'):
            for instrument in (ALPHA, BRAVO):
                harness.buy(strategy, instrument.conid, 40)
        harness.manage()
        assert len(broker.working_stops()) == 4, 'premise: four holdings, each with its stop'
        asked, resolve = [], broker.resolve
        broker.resolve = lambda *args, **kwargs: asked.append(args) or resolve(*args, **kwargs)
        for _ in range(4):
            harness.clock.advance(1)
            harness.manage()
        assert asked == [] and len(broker.working_stops()) == 4 and broker.cancel_calls == []


def test_a_working_stop_is_never_re_priced_when_the_row_starts_to_state_an_increment(tmp_path, monkeypatch):
    executor, sdk = _executor(tmp_path, monkeypatch, entry=123.40)
    executor._process_signal(make_work(quantity=7))
    stop, = sdk.protective_calls
    assert stop['aux_price'] == 113.52, 'premise: placed on the cent grid'
    sdk.secdef.minTick = 0.1                                                # 113.52 is not a price on this grid
    for _ in range(3):
        executor._snapshot_cache = None
        executor.manage_positions()
    assert len(sdk.protective_calls) == 1 and sdk.cancel_calls == []
    assert executor.state.open_position(OWNER, CONID)['protective_order_id'] == 900


def test_a_stop_re_placed_after_an_add_is_priced_on_the_increment():
    with ExecutorHarness() as harness:
        broker = harness.broker
        broker.instruments[ALPHA.conid] = ALPHA._replace(price=123.40)
        definition = broker._definition
        broker._definition = lambda item: _with_min_tick(definition(item), 0.1)
        harness.buy('orb_alpha', ALPHA.conid, 140, pyramid_max_adds=1)
        harness.clock.advance(60)
        harness.buy('orb_alpha', ALPHA.conid, 60, pyramid_max_adds=1)
        harness.manage()
        first, second = [call for call in broker.protective_calls]
        assert (first['quantity'], first['aux_price']) == (140.0, 113.5)
        assert (second['quantity'], second['aux_price']) == (200.0, 113.5)
        assert [row['totalQuantity'] for row in broker.working_stops('orb_alpha', ALPHA.conid)] == [200.0]
        assert broker.violations == []


def _with_min_tick(definition, tick):
    definition.minTick = tick
    return definition


# ---------------------------------------------------------------------------
# What is said
# ---------------------------------------------------------------------------

def _lines(caplog, level=logging.INFO):
    return [record.getMessage() for record in caplog.records
            if record.levelno >= level and 'protective stop' in record.getMessage()]


def test_the_placed_line_names_the_grid_when_it_is_not_the_cent_and_is_unchanged_when_it_is(
        tmp_path, monkeypatch, caplog):
    for name in ('coarse', 'cent', 'finer', 'none'):
        (tmp_path / name).mkdir()
    executor, sdk = _executor(tmp_path / 'coarse', monkeypatch, entry=5001.25)
    sdk.secdef.minTick = 0.25
    with caplog.at_level('INFO', logger='auto_executor'):
        executor._process_signal(make_work(quantity=7))
    assert _lines(caplog) == ['auto-executor: protective stop placed for orb_test conId 1111 - SELL 7 STP 4601 GTC '
                              "(order 900), priced on the instrument's minimum tick of 0.25"]
    caplog.clear()
    for name, tick in (('cent', 0.01), ('finer', 0.001), ('none', None)):
        executor, sdk = _executor(tmp_path / name, monkeypatch, entry=5001.25)
        sdk.secdef.minTick = tick
        with caplog.at_level('INFO', logger='auto_executor'):
            executor._process_signal(make_work(quantity=7))
        assert _lines(caplog) == ['auto-executor: protective stop placed for orb_test conId 1111 - '
                                  'SELL 7 STP 4601.15 GTC (order 900)']
        caplog.clear()


def test_an_entry_at_or_under_one_increment_gets_no_stop_and_one_warning_that_names_the_increment(
        tmp_path, monkeypatch, caplog):
    """State d. Before, a cent price was sent - 0.24 to an exchange that ticks
    in 0.25 - rejected, and retried with backoff for as long as the holding was held."""
    executor, sdk = _executor(tmp_path, monkeypatch, entry=0.30, percent='20')
    sdk.secdef.minTick = 0.25
    with caplog.at_level('INFO', logger='auto_executor'):
        executor._process_signal(make_work(quantity=7))
        for _ in range(3):
            executor._snapshot_cache = None
            executor.manage_positions()
    assert sdk.protective_calls == [] and sdk.cancel_calls == []
    held = executor.state.open_position(OWNER, CONID)
    assert held['quantity'] == 7 and held['protective_order_id'] is None
    assert executor.intents.all(strategy=OWNER, conid=CONID, kind='PROTECTIVE') == []
    assert _lines(caplog, logging.WARNING) == [
        "auto-executor: NO protective stop can be placed for orb_test conId 1111: no multiple of the instrument's "
        'minimum tick 0.25 lies strictly between 0 and the entry cost 0.3 at a stop distance of 20.0% '
        '(MMR_PROTECTIVE_STOP_PCT); the holding has no broker-side disaster stop']
    # Every pass still retries: the moment a stop can be priced, it is placed.
    sdk.secdef.minTick = 0.05
    executor._snapshot_cache = None
    executor.manage_positions()
    stop, = sdk.protective_calls
    assert (stop['quantity'], stop['aux_price']) == (7.0, 0.2)


def test_the_cent_grids_own_report_is_the_line_it_was(tmp_path, monkeypatch, caplog):
    """A holding no cent price fits (the percentage is 100) is reported in the
    words it always was, whatever the row states: that pass reads no row."""
    executor, sdk = _executor(tmp_path, monkeypatch, entry=100.0, percent='100')
    sdk.secdef.minTick = 0.25
    lookups = _counting_lookups(sdk)
    with caplog.at_level('INFO', logger='auto_executor'):
        executor._process_signal(make_work(quantity=7))
        asked = len(lookups)
        executor._snapshot_cache = None
        executor.manage_positions()
    assert len(lookups) == asked and sdk.protective_calls == []
    assert _lines(caplog, logging.WARNING) == [
        'auto-executor: NO protective stop can be placed for orb_test conId 1111: no stop price strictly between 0 '
        'and the entry cost 100.0 exists at a stop distance of 100.0% (MMR_PROTECTIVE_STOP_PCT); the holding has '
        'no broker-side disaster stop']
