"""How long a quote request can take: the three waits, pinned in both directions.

An order that uses a quote waits for it before it takes the account order lock
(until 2026-12 with the lock: gap G93). That time is decided
by three numbers in ``IBAIORx.__get_single_mrkt_data`` - 4 s for bid / ask /
last, 2 s more for the previous close and volume, 15 s before a silent request
is given up on - and before this file no assertion bounded any of them from
above: ten times the hard wait, or ten times the partial wait, passed every
test (G90).

Every duration here is measured on the harness's virtual clock
(``tests/snapshot_path_harness.py``): the real function runs its real waits,
the loop's clock jumps to each timer, and the elapsed time is compared with
the documented number exactly. A wait made longer fails; so does one made
shorter. ``get_snapshot`` is called the way every production caller calls it,
with no timeout of its own.
"""
import asyncio

import pytest
from ib_async import Contract
from hypothesis import HealthCheck, given, settings, strategies as st

from snapshot_path_harness import KnownDefect, Wire, at, known_defect, now, run_virtual, stock
from trader.listeners import ibreactive

AAPL = stock(265598, 'AAPL')
MSFT = stock(272093, 'MSFT')
BHP = stock(4036812, 'BHP', currency='AUD', exchange='ASX', primary='ASX')

# The documented bounds (CLAUDE.md "Snapshot completion is two-stage"; the hard
# wait is the 15 s every silent quote costs). Written out, not imported: this
# file is the pin.
PARTIAL = 4.0       # for bid, ask and last
GRACE = 2.0         # more, for the previous close and volume
HARD = 15.0         # before a request that produced nothing is given up on
SETTLE = 0.1        # the pause between the answer and its return
EXACT = dict(abs=1e-6)

QUOTE = dict(bid=410.10, ask=410.30, last=410.25)
EXTRAS = dict(close=407.80, volume=5_400.0)
VALUES = {**QUOTE, **EXTRAS}


async def _timed(wire: Wire, contract, deliveries=(), *, stream_id=None):
    """Ask for a quote; deliver ``(seconds, fields)`` on its request; return
    ``(ticker, exception, seconds it took)``."""
    started = now()
    pending = asyncio.ensure_future(wire.rx.get_snapshot(contract))
    await asyncio.sleep(0)                               # the request goes out; no time passes
    req_id = stream_id if stream_id is not None else wire.request_id(contract.conId)
    for seconds, fields in deliveries:
        at(seconds, lambda fields=fields: wire.quote(req_id, **fields))
    try:
        return await pending, None, now() - started
    except Exception as ex:                              # noqa: BLE001 - the exception is the observation
        return None, ex, now() - started


def _ask(contract, deliveries=(), *, stream=None):
    """Run one quote request on a fresh connection. ``stream`` is the state of
    the instrument's live stream (a dict of fields, ``{}`` for a silent one),
    or None for an instrument that has no stream."""
    async def main():
        wire = Wire()
        stream_id = None
        if stream is not None:
            stream_id = wire.open_stream(contract)
            if stream:
                wire.quote(stream_id, **stream)
        mark = wire.mark()
        ticker, ex, took = await _timed(wire, contract, deliveries, stream_id=stream_id)
        return wire, mark, ticker, ex, took
    return run_virtual(main)


# --------------------------------------------------------------------------- the hard wait
@pytest.mark.parametrize('stream', [None, {}], ids=['no-stream', 'beside-a-silent-live-stream'])
def test_a_request_that_hears_nothing_is_given_up_on_at_the_hard_wait(stream):
    wire, mark, ticker, ex, took = _ask(MSFT, stream=stream)
    assert isinstance(ex, TimeoutError), f'a silent request returned {ticker!r}'
    assert took == pytest.approx(HARD, **EXACT)
    assert f'No market data received for MSFT (conId={MSFT.conId}) within {HARD}s' in str(ex)
    assert wire.cancels(mark) == [], 'giving up on a quote cancels nothing'
    if stream is not None:
        assert wire.stream_is_live(MSFT), 'the strategy feed survives a quote request that timed out'


def test_a_tick_that_comes_after_the_hard_wait_is_too_late():
    _, _, ticker, ex, took = _ask(MSFT, [(HARD + 0.5, VALUES)])
    assert isinstance(ex, TimeoutError) and took == pytest.approx(HARD, **EXACT)


def test_every_member_of_a_batch_is_given_up_on_at_the_same_hard_wait():
    """The batch the rebalancer prices from waits for a silent name no longer
    than a single quote does, and the names that answered are not lost."""
    async def main():
        wire = Wire()
        started = now()
        pending = asyncio.ensure_future(wire.rx.get_snapshots_batch([AAPL, MSFT, BHP]))
        await asyncio.sleep(0)
        at(0.5, lambda: wire.quote(wire.request_id(AAPL.conId), **VALUES))
        at(0.9, lambda: wire.quote(wire.request_id(BHP.conId), bid=40.10, ask=40.30, last=40.25, close=39.0, volume=7.0))
        rows = await pending
        return rows, now() - started

    rows, took = run_virtual(main)
    assert took == pytest.approx(HARD, **EXACT)
    assert {row['conId']: row['last'] for row in rows} == {AAPL.conId: 410.25, BHP.conId: 40.25}


# --------------------------------------------------------------------------- the partial wait and the grace
def test_a_complete_answer_is_returned_as_soon_as_it_has_settled():
    _, _, ticker, ex, took = _ask(MSFT, [(0.7, VALUES)])
    assert ex is None and took == pytest.approx(0.7 + SETTLE, **EXACT)
    assert (ticker.bid, ticker.ask, ticker.last, ticker.close, ticker.volume) == (410.10, 410.30, 410.25, 407.80, 5_400.0)


def test_a_partial_answer_is_returned_when_the_partial_wait_is_over():
    """A last and no book (after hours): the request waits the partial wait
    for the book, then returns what it has."""
    _, _, ticker, ex, took = _ask(MSFT, [(0.5, dict(last=410.25, **EXTRAS))])
    assert ex is None and took == pytest.approx(PARTIAL + SETTLE, **EXACT)
    assert ticker.last == 410.25 and ticker.bid != ticker.bid and ticker.ask != ticker.ask     # NaN: never quoted


def test_a_partial_answer_without_the_previous_close_waits_the_grace_as_well():
    _, _, ticker, ex, took = _ask(MSFT, [(0.5, dict(last=410.25))])
    assert ex is None and took == pytest.approx(PARTIAL + GRACE + SETTLE, **EXACT)
    assert ticker.last == 410.25


def test_a_quote_without_the_previous_close_and_volume_waits_the_grace_for_them_and_no_longer():
    _, _, ticker, ex, took = _ask(MSFT, [(0.7, QUOTE)])
    assert ex is None and took == pytest.approx(0.7 + GRACE + SETTLE, **EXACT)
    assert ticker.close != ticker.close, 'the previous close never came; the quote is returned without it'


def test_the_grace_ends_when_the_previous_close_and_volume_arrive():
    _, _, ticker, ex, took = _ask(MSFT, [(0.7, QUOTE), (1.5, EXTRAS)])
    assert ex is None and took == pytest.approx(1.5 + SETTLE, **EXACT)
    assert (ticker.close, ticker.volume) == (407.80, 5_400.0)


def test_a_first_tick_between_the_partial_wait_and_the_hard_wait_is_accepted_when_it_comes():
    _, _, ticker, ex, took = _ask(MSFT, [(9.0, dict(last=410.25, **EXTRAS))])
    assert ex is None and took == pytest.approx(9.0 + SETTLE, **EXACT)


def test_the_longest_a_quote_can_take_is_the_hard_wait_plus_the_grace():
    """The worst case an order pays: a first tick just inside the hard wait,
    with no previous close - the hard wait, the grace and the settle."""
    _, _, ticker, ex, took = _ask(MSFT, [(HARD - 0.1, dict(last=410.25))])
    assert ex is None and took == pytest.approx(HARD - 0.1 + GRACE + SETTLE, **EXACT)
    assert took < HARD + GRACE + SETTLE


@pytest.mark.parametrize('stream, expected', [
    (dict(last=348.56, **EXTRAS), PARTIAL + SETTLE),                    # a last and no book
    (dict(last=348.56), PARTIAL + GRACE + SETTLE),                      # ... and no previous close
    (dict(bid=348.4, ask=348.6, **EXTRAS), PARTIAL + SETTLE),           # a book and no last
    (dict(close=349.0), PARTIAL + GRACE + SETTLE),                      # only yesterday's close
], ids=['last', 'last-no-close', 'book-no-last', 'close-only'])
def test_a_quiet_partly_filled_live_stream_costs_the_same_waits(stream, expected):
    """The state a published instrument is in after hours, and the one a
    direct ``close`` meets: its stream has data, will not tick again, and the
    quote is that data - after the partial wait, not after the hard one."""
    wire, mark, ticker, ex, took = _ask(AAPL, stream=stream)
    assert ex is None and ticker is wire.ib.ticker(AAPL)
    assert took == pytest.approx(expected, **EXACT)
    assert wire.requests(since=mark) == [] and wire.cancels(mark) == []


# --------------------------------------------------------------------------- every schedule
FIELDS = ('bid', 'ask', 'last', 'close', 'volume')
# Tick times on a grid that never coincides with a timer of the request
# (4, 6, 15, any tick + 2, any of those + 0.1): an exact tie between a tick
# and a timeout is decided by heap order, which is not the subject.
_TIMES = st.integers(min_value=0, max_value=57).map(lambda k: round(0.05 + 0.37 * k, 2))
_TICKS = st.lists(st.tuples(_TIMES, st.sets(st.sampled_from(FIELDS), min_size=1)), max_size=6,
                  unique_by=lambda tick: tick[0])
_STREAM = st.one_of(st.none(), st.sets(st.sampled_from(FIELDS)))


def _expected(ticks, stream):
    """The documented two-stage wait, written down independently of the code:
    ``('fast', 0)``, ``('quote', seconds)`` or ``('timeout', seconds)``."""
    have = set(stream or ())                                  # what the instrument's Ticker already holds
    if stream is not None and {'bid', 'ask', 'last'} <= have:
        return 'fast', 0.0                                    # the live stream's Ticker is the answer
    events = sorted(ticks)
    if stream is not None and have & {'bid', 'ask', 'last', 'close'}:
        events = [(0.0, set())] + events                      # a partly filled stream is its own first answer
    first = complete = extras = None
    for seconds, fields in events:
        have |= fields
        first = seconds if first is None else first
        if complete is None and {'bid', 'ask', 'last'} <= have:
            complete = seconds
        if extras is None and {'close', 'volume'} <= have:
            extras = seconds
    if complete is not None and complete < PARTIAL:
        proceed = complete
    elif first is not None and first < PARTIAL:
        proceed = PARTIAL
    elif first is not None and first < HARD:
        proceed = first
    else:
        return 'timeout', HARD
    if extras is not None and extras <= proceed:
        done = proceed
    elif extras is not None and extras < proceed + GRACE:
        done = extras
    else:
        done = proceed + GRACE
    return 'quote', done + SETTLE


@settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(ticks=_TICKS, stream=_STREAM)
def test_for_every_tick_schedule_the_request_ends_when_the_documented_waits_say(ticks, stream):
    stream_fields = None if stream is None else {name: VALUES[name] for name in stream}
    deliveries = [(seconds, {name: VALUES[name] for name in fields}) for seconds, fields in ticks]
    wire, mark, ticker, ex, took = _ask(MSFT, deliveries, stream=stream_fields)
    kind, seconds = _expected(ticks, stream)

    # A quote request ends, and what bounds it does not depend on the schedule.
    assert took <= HARD + GRACE + SETTLE + 1e-6
    if any(t < PARTIAL for t, _ in ticks) or (stream and set(stream) & {'bid', 'ask', 'last', 'close'}):
        assert took <= PARTIAL + GRACE + SETTLE + 1e-6, 'something had arrived inside the partial wait'

    assert took == pytest.approx(seconds, **EXACT), (kind, seconds)
    if kind == 'timeout':
        assert isinstance(ex, TimeoutError)
    else:
        assert ex is None
        # what is returned holds every field IBKR had delivered by then
        delivered = set(stream or ())
        for t, fields in ticks:
            assert abs(t - took) > 1e-6, 'the grid let a tick tie with the return'
            if t < took:
                delivered |= fields
        for name in FIELDS:
            value = getattr(ticker, name)
            assert (value == VALUES[name]) if name in delivered else (value != value), name
    assert wire.cancels(mark) == []
    if stream is not None:
        assert wire.stream_is_live(MSFT) and wire.requests(since=mark) == []


# --------------------------------------------------------------------------- the bounds have one home
def test_the_three_bounds_are_module_constants_with_the_documented_values():
    """The numbers every test above measures are named, in one place, so that
    the time an order can hold the lock for a quote is something that can be
    read, asserted and reviewed."""
    assert (ibreactive.PARTIAL_WAIT, ibreactive.EXTRAS_GRACE, ibreactive.HARD_WAIT) == (PARTIAL, GRACE, HARD)


def test_the_quote_path_waits_what_the_constants_say(monkeypatch):
    """... and they are what the quote path reads, not a copy of them: with
    the partial wait and the grace changed, the same requests take the new
    times. (The hard wait is the default of the private function's
    ``wait_timeout``; its value is pinned by the silent-request tests.)"""
    monkeypatch.setattr(ibreactive, 'PARTIAL_WAIT', 1.5)
    monkeypatch.setattr(ibreactive, 'EXTRAS_GRACE', 0.25)
    _, _, _, ex, took = _ask(MSFT, [(0.5, dict(last=410.25))])
    assert ex is None and took == pytest.approx(1.5 + 0.25 + SETTLE, **EXACT)
    _, _, _, ex, took = _ask(MSFT, [(0.7, QUOTE)])
    assert ex is None and took == pytest.approx(0.7 + 0.25 + SETTLE, **EXACT)
    _, _, _, ex, took = _ask(MSFT)
    assert isinstance(ex, TimeoutError) and took == pytest.approx(HARD, **EXACT), (
        'a silent request is still given up on at the hard wait, however short the partial wait')


# --------------------------------------------------------------------------- BUG-112 (second half)
@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-112: a wait_timeout below the partial wait is not honoured - a silent request asked '
                          'to give up after 1.0s raises after 4.5s, in a message that says "within 1.0s"')
def test_a_callers_shorter_wait_is_the_wait():
    """Latent: no production caller passes a timeout. The message already
    states the bound the caller gave; the wait should be that bound."""
    async def main():
        wire = Wire()
        started = now()
        with pytest.raises(TimeoutError, match='within 1.0s'):
            await wire.rx._IBAIORx__get_single_mrkt_data(MSFT, snapshot=True, wait_timeout=1.0)
        return now() - started

    took = run_virtual(main)
    known_defect(took <= 1.0 + 1e-6, f'asked to wait 1.0s, waited {took:.1f}s')


def _forex():
    from ib_async import Contract
    return Contract(secType='CASH', conId=12087792, symbol='EUR', exchange='IDEALPRO', currency='USD')


def test_spot_fx_waits_for_both_sides_and_previous_close_without_trade_or_volume():
    _, _, ticker, error, took = _ask(_forex(), [
        (0.1, dict(bid=1.05)), (0.3, dict(ask=1.06)), (0.5, dict(close=1.04))])
    assert error is None
    assert (ticker.bid, ticker.ask, ticker.close) == (1.05, 1.06, 1.04)
    assert took == pytest.approx(0.5 + SETTLE, **EXACT)


def test_spot_gold_has_no_last_trade_either():
    """`glance XAUUSD` said that there is no quote: it waits three seconds for one, and this waited for a trade that never comes (2026-12-23)."""
    from ib_async import Contract
    gold = Contract(secType='CMDTY', conId=69067924, symbol='XAUUSD', exchange='SMART', currency='USD')
    _, _, ticker, error, took = _ask(gold, [(0.1, dict(bid=3646.57)), (0.3, dict(ask=3646.98)), (0.5, dict(close=3625.6))])
    assert error is None and (ticker.bid, ticker.ask) == (3646.57, 3646.98) and took == pytest.approx(0.5 + SETTLE, **EXACT)


def test_spot_fx_does_not_complete_on_an_unavailable_ask():
    _, _, ticker, error, took = _ask(_forex(), [
        (0.1, dict(bid=1.05, ask=-1, close=1.04)), (0.4, dict(ask=1.06))])
    assert error is None and ticker.ask == 1.06
    assert took == pytest.approx(0.4 + SETTLE, **EXACT)


def test_streaming_spot_fx_needs_no_last_trade_or_new_request():
    wire, mark, ticker, error, took = _ask(_forex(), stream=dict(bid=1.05, ask=1.06))
    assert error is None and ticker.bid == 1.05 and ticker.ask == 1.06
    assert took == 0 and wire.cancels(mark) == []


# ── IB's own word that a quote has all that there is for it ──────────────────

def _told_the_end(values, end, more=()):
    """What a quote is answered with, and after how long, when these values come at 0.2 s and IB ends it at ``end``. ``more``: values that come later."""
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0)
        began, request = now(), wire.request_id(MSFT.conId)
        at(0.2, lambda: wire.receive(*wire.quote_frames(request, **values), *([wire.snapshot_end_frame(request)] if end == 0.2 else [])))          # in one packet, as IB sends it
        for second, later in more:
            at(second, lambda later=later: wire.quote(request, **later))
        if end != 0.2:
            at(end, lambda: wire.snapshot_end(request))
        return await pending, now() - began
    return run_virtual(main)


@pytest.mark.parametrize('values', [QUOTE, {**QUOTE, 'close': 407.8}, {**QUOTE, 'volume': 5.0}], ids=['a future without a volume', 'no volume', 'no close'])
def test_a_complete_quote_that_ib_ends_waits_for_no_close_and_no_volume(values):
    """An ounce of gold has no volume in its quote: every opening waited 2.3 s for it, 3.2 s in all."""
    ticker, took = _told_the_end(values, 0.2)
    assert took == pytest.approx(0.2 + SETTLE, **EXACT) and ticker.last == values['last']


def test_it_ends_when_ib_says_so_and_not_before():
    assert _told_the_end(QUOTE, 1.5)[1] == pytest.approx(1.5 + SETTLE, **EXACT)
    ticker, took = _told_the_end(QUOTE, 1.5, [(1.0, EXTRAS)])
    assert took == pytest.approx(1.0 + SETTLE, **EXACT) and ticker.volume == EXTRAS['volume']
    assert _told_the_end(QUOTE, 11.0)[1] == pytest.approx(0.2 + GRACE + SETTLE, **EXACT)


@pytest.mark.parametrize('values, waits', [(dict(last=348.56, **EXTRAS), PARTIAL + SETTLE), (dict(last=348.56), PARTIAL + GRACE + SETTLE), (dict(bid=5.0, ask=5.01), PARTIAL + GRACE + SETTLE),
                                           (dict(close=187.48), PARTIAL + GRACE + SETTLE), (dict(bid=-1.0, ask=-1.0, last=58.66, close=57.81), 0.2 + GRACE + SETTLE),
                                           (dict(bid=5.0, ask=5.01, last=-1.0), 0.2 + GRACE + SETTLE)],
                         ids=['no bid and no ask', 'a last', 'no last', 'yesterday', 'after the close', 'never traded'])
def test_one_without_its_prices_waits_as_it_did(values, waits):
    """An order that is stated in money can be sized on what a stream brings meanwhile: cut short, such a sale was refused for want of a bid (the twenty-ninth review)."""
    assert _told_the_end(values, 0.2)[1] == pytest.approx(waits, **EXACT)


def test_a_connection_that_ends_is_no_word_of_ibs_about_the_quote():
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.2)
        wire.quote(wire.request_id(MSFT.conId), **QUOTE)
        wire.ib.client._onSocketDisconnected('')
        await asyncio.sleep(1.0)
        waiting = not pending.done()
        pending.cancel()
        return waiting
    assert run_virtual(main)


@pytest.mark.parametrize('begins', [-0.1, 0.0, 0.035, 0.09], ids=['before', 'with the end', '35 ms after it', '90 ms after it'])
@pytest.mark.parametrize('stream', [dict(bid=6.0, ask=6.01, last=6.0, halted=0.0), dict(bid=5.0, ask=5.01, last=5.0, halted=1.0)], ids=['another price', 'a halt'])
def test_a_stream_that_begins_beside_it_is_heard_as_before(begins, stream):
    """An order that was sized at 5.00 beside a stream at 6.00 bought 1,800 where the limit on one position had refused it, and one of a halted share was
    not refused; a sale of 9,000 in money sent 1,800 for 1,500 (the twenty-seventh review)."""
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.2)
        once, mark = wire.request_id(MSFT.conId), wire.mark()

        def stream_begins():
            wire.rx.subscribe_contract_direct(MSFT)
        def ends():
            wire.receive(*wire.quote_frames(once, bid=5.0, ask=5.01, last=5.0, halted=0.0), wire.snapshot_end_frame(once))
        at(0.2, ends)
        at(0.2 + begins, stream_begins)
        at(0.8, lambda: wire.quote(wire.request_id(MSFT.conId, mark), **stream))
        began = now()
        answer = await pending
        return answer.last, answer.halted, now() - began
    last, halted, took = run_virtual(main)
    assert (last, halted) == (stream['last'], stream['halted']) and took == pytest.approx(0.2 + GRACE + SETTLE, abs=0.02)


def test_what_a_quote_listened_with_is_let_go():
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0)
        request = wire.request_id(MSFT.conId)
        ticker = wire.ib.wrapper.subscriptions.get_sub(request).ticker
        wire.quote(request, **VALUES)
        await pending
        return len(ticker.updateEvent.done_event)
    assert run_virtual(main) == 0


def test_a_pair_whose_bid_is_above_its_ask_is_no_complete_quote_for_having_a_last():
    async def main():
        wire = Wire()
        pair = Contract(conId=12087792, symbol='EUR', secType='CASH', exchange='IDEALPRO', currency='USD')
        pending = asyncio.ensure_future(wire.rx.get_snapshot(pair))
        await asyncio.sleep(0)
        began, request = now(), wire.request_id(pair.conId)
        wire.receive(*wire.quote_frames(request, bid=1.07, ask=1.06, last=1.065), wire.snapshot_end_frame(request))
        await pending
        return now() - began
    assert run_virtual(main) >= PARTIAL
