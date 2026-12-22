"""The trading loop's position monitor: never silently blind, never on an old price,
never the wrong way round. (G89, X08-D28; BUG-100)

Between cycles the loop asks for a quote of every tracked position and, when one
has moved through its stop or its target, tells the model so ("STOP-LOSS ...
Consider closing"). It places no order itself - but an agent running unattended
acts on what it is told, and on what it is NOT told.

Three ways it went wrong (BUG-100), each a strict xfail here until fix unit U18
repaired the monitor:

* the quote helper's own timeout answer, ``{"data": None, "timed_out": True}``, was
  iterated: TypeError out of the check and out of the hook, no "MONITORING
  DEGRADED", on every pass of the outage. Unparseable output did the same;
* with no last trade the PREVIOUS session's close was taken for the current price:
  a long from 50 whose bid is 45 produced no alert of any kind;
* any side but the exact string LONG was a short: `track_position("BHP", "buy", ...)`
  reported a 4% rise as STOP-LOSS and a 4% fall as "TARGET-HIT ... adding".

The first two are plain tests since. Of the third, the MONITOR's half is repaired
and stated in tests/test_loop_engine_judgement.py: a record whose side is not LONG
or SHORT is never judged - every check names it in a MONITORING DEGRADED alert,
with the reason - so no advice is the wrong way round any more. What the two pins
here ask for beyond that - that `track_position` REFUSES such a position when it
is tracked - is still a strict xfail, and is not work that is waiting to be done:
it was built, reviewed and taken out again, because refusing means raising, and
an exception ends the helpers block the call is written in. An order statement
after it in that block - a cover, a partial exit, a protective stop - is then not
sent, where today it is (tests/test_loop_engine_exits.py, part 4). Whether that
is acceptable is the owner's decision (DECISION_TRACK_POSITION below).

(A batch that IS a list, but of entries the check cannot read - nulls, text, a
price that is not a number - raised the same way. That is not the trigger BUG-100
registers; it was xfail(strict) under a marker of its own, so that repairing the
registered crash expired exactly the registered xfails. The one repair closed both.)

Also still a strict xfail is the part of BUG-100 that is not the monitor's: which
source answers a batch that names none (the snapshot helpers' default; owner
decision 22e). It is at the end of this file.

What the model is told, it is told through the hook the runtime calls. Which alert
a position gets is judged on the check; that the alerts REACH the model - one
message per pass, the degraded alert included, and nothing when nothing is due -
is judged on the hook itself.

Until this file the module could not be imported by a test at all; the arithmetic,
the degraded alert and the choice of price could all be changed unnoticed.

The engine is loaded with a stub runtime; ``MMRHelpers`` is a scripted stand-in,
except where the real helper and the real CLI are what is being asked about.
"""
from __future__ import annotations

import asyncio
import itertools
import json
import math
from types import SimpleNamespace

import pytest
import yaml
from hypothesis import assume, given, settings
from hypothesis import strategies as st
from ib_async import Contract

import trader.mmr_cli as cli
from agent_surface_harness import (PARSER, REPO, RecordingRpc, load_helpers,  # noqa: F401 (fixtures)
                                   load_loop_engine, no_role_from_the_shell, nothing_leaves_the_process,
                                   outlives_its_budget, run_mmr, sdk_over)
from trader.common.ib_compat import new_ticker
from trader.sdk import normalize_ib_quote

DECISION_22E = pytest.mark.xfail(strict=True, reason=(
    'decision needed: 22e - the part of BUG-100 that is not the monitor (the rest was repaired by fix unit U18): '
    'the snapshot helpers declare source="ib" and state a source to the CLI only when it is NOT ib, so a batch '
    'that names no venue is answered by the configured source (TwelveData as shipped). Whether the helpers\' '
    'default means IB or the configured source is the owner\'s, and is settled in the helpers, not in the loop'))

DECISION_TRACK_POSITION = pytest.mark.xfail(strict=True, reason=(
    'decision needed: new, not yet numbered (review of fix unit U18, 2026-12-14) - BUG-100, the track_position '
    'half: track_position stores a position that is outside its documented domain (a side that is not LONG or '
    'SHORT, an entry or a quantity that is not above 0, a stop that is not negative, a target that is not '
    'positive, a symbol that is not a non-empty string). Refusing it there means raising, and an exception ends '
    'the helpers block the call is written in: an order statement after it in that block - a cover, a partial '
    'exit, a protective stop - is then not sent, where today it is (tests/test_loop_engine_exits.py, part 4). '
    'The monitor itself no longer misreads such a record: every check names it in MONITORING DEGRADED instead '
    'of guessing its side or dividing by its entry (tests/test_loop_engine_judgement.py). One such position '
    'still makes the ENGINE raise, as it did before the unit: while a symbol that is not text (a conId, None) '
    'is tracked, the hook\'s cycle pass and TradingLoop.start() fail where they join the watchlist\'s keys '
    '(TypeError) - no cycle prompt is injected, and a block that calls start_trading_loop() ends at that call '
    '(tests/test_loop_engine_judgement.py, '
    'test_today_a_symbol_that_is_not_text_is_stored_and_every_cycle_pass_and_start_raise_on_it). That ends '
    'with the refusal, or with a repair of those two lines - which is not this unit\'s either: a block that '
    'calls the hook or start() would then run on where it ends today. Accept the refusal with its consequence, '
    'or leave the call as it is'))

_SETTINGS = settings(max_examples=200, deadline=None)


class _Quotes:
    """A scripted ``MMRHelpers``: answers the batch (and the per-symbol fallback) with
    what the test says, and keeps what it was asked."""

    def __init__(self, batch, single=None):
        self.batch, self.single, self.asked = batch, single or {}, []

    async def snapshots_batch(self, symbols, exchange='', currency=''):
        self.asked.append(('batch', list(symbols), exchange, currency))
        if isinstance(self.batch, BaseException):
            raise self.batch
        return self.batch

    async def snapshot(self, symbol, exchange='', currency=''):
        self.asked.append(('single', symbol, exchange, currency))
        answer = self.single.get(symbol)
        if isinstance(answer, BaseException):
            raise answer
        return answer


def _monitor(batch, positions, *, single=None, **config):
    """Track ``positions`` - (symbol, side, entry, quantity[, stop %, target %]) - and
    run one check against ``batch``. Returns (alerts, the engine, the quotes)."""
    quotes = _Quotes(batch, single)
    engine = load_loop_engine(helpers=quotes)
    engine.TradingLoop.config.update(config)
    for position in positions:
        asyncio.run(engine.track_position(*position))
    return asyncio.run(engine.TradingLoop._check_tracked_positions()), engine, quotes


def _degraded(alerts) -> list:
    return [alert for alert in alerts if alert.startswith('MONITORING DEGRADED')]


def _named_degraded(alerts) -> set:
    """The symbols a MONITORING DEGRADED alert says it could not price."""
    named = set()
    for alert in _degraded(alerts):
        listed = alert.split('no current price for ', 1)[1].split(' — ', 1)[0]
        named |= {symbol.strip() for symbol in listed.split(',')}
    return named


# --------------------------------------------------------------------------- the judgement

def _own_move_pct(side: str, entry: float, price: float) -> float:
    """The position's own P&L in percent - written out here, not taken from the code:
    a long gains when the price rises, a short when it falls."""
    return (price - entry) / entry * 100.0 if side == 'LONG' else (entry - price) / entry * 100.0


@_SETTINGS
@given(side=st.sampled_from(['LONG', 'SHORT']),
       entry=st.floats(min_value=0.05, max_value=5000.0),
       move=st.floats(min_value=-0.6, max_value=0.6),
       stop_pct=st.floats(min_value=-25.0, max_value=-0.1),
       add_pct=st.floats(min_value=0.1, max_value=25.0),
       quantity=st.integers(min_value=1, max_value=100_000))
def test_a_position_is_judged_on_its_own_side(side, entry, move, stop_pct, add_pct, quantity):
    """For every long and every short: a loss through the stop is a STOP-LOSS that says
    to consider closing, a gain through the target is a TARGET-HIT, anything between
    is silence - and never the other way round. The alert states the move as the
    position's own, in percent of its entry."""
    price = entry * (1.0 + move)
    own = _own_move_pct(side, entry, price)
    assume(abs(own - stop_pct) > 1e-6 and abs(own - add_pct) > 1e-6)          # not on a threshold's edge
    alerts, _, _ = _monitor({'data': [{'symbol': 'BHP', 'last': price}]},
                            [('BHP', side, entry, quantity, stop_pct, add_pct)])
    if own <= stop_pct:
        (alert,) = alerts
        assert alert.startswith(f'STOP-LOSS BHP: {side} {quantity}@{entry:.2f}, now {price:.2f} ({own:+.2f}%)')
        assert 'Consider closing' in alert and 'adding' not in alert
    elif own >= add_pct:
        (alert,) = alerts
        assert alert.startswith(f'TARGET-HIT BHP: {side} {quantity}@{entry:.2f}, now {price:.2f} ({own:+.2f}%)')
        assert 'Consider closing' not in alert
    else:
        assert alerts == []


@pytest.mark.parametrize('side,price,expected', [
    ('LONG', 48.00, 'STOP-LOSS'), ('LONG', 52.00, 'TARGET-HIT'), ('LONG', 50.20, None),
    ('SHORT', 52.00, 'STOP-LOSS'), ('SHORT', 48.00, 'TARGET-HIT'), ('SHORT', 49.80, None),
    ('long', 48.00, 'STOP-LOSS'), ('Short', 52.00, 'STOP-LOSS'),
])
def test_four_percent_either_way_from_fifty(side, price, expected):
    """The property above in numbers a person can check: entry 50.00, stop -1.5%,
    target +2.0%. (`long` / `Short` are the spellings upper-casing repairs.)"""
    alerts, _, _ = _monitor({'data': [{'symbol': 'BHP', 'last': price}]}, [('BHP', side, 50.00, 350, -1.5, 2.0)])
    assert [alert.split(' ')[0] for alert in alerts] == ([expected] if expected else [])


@pytest.mark.parametrize('side,price,expected', [
    ('SHORT', 101.51, 'STOP-LOSS BHP: SHORT 350@100.00, now 101.51 (-1.51%). Threshold: -1.5%. Consider closing.'),
    ('SHORT', 101.49, None),
    ('SHORT', 98.02, None),
    ('SHORT', 97.99, 'TARGET-HIT BHP: SHORT 350@100.00, now 97.99 (+2.01%). Threshold: +2.0%. '
                     'Consider taking profit or adding.'),
    ('LONG', 98.49, 'STOP-LOSS BHP: LONG 350@100.00, now 98.49 (-1.51%). Threshold: -1.5%. Consider closing.'),
    ('LONG', 98.51, None),
    ('LONG', 101.98, None),
    ('LONG', 102.01, 'TARGET-HIT BHP: LONG 350@100.00, now 102.01 (+2.01%). Threshold: +2.0%. '
                     'Consider taking profit or adding.'),
], ids=lambda value: None if value is None or len(str(value)) > 12 else str(value))
def test_a_cent_either_side_of_a_threshold_measured_against_the_entry(side, price, expected):
    """From an entry of 100.00, stop -1.5%, target +2.0%: one cent through a threshold
    is an alert and one cent short of it is silence, for a short as for a long, and
    the alert - word for word - prints the move in percent OF THE ENTRY. (Measured
    against the current price instead, a short that is 1.51% under water reads
    -1.49% and is not reported, and one 1.98% in profit reads +2.02% and is.)"""
    alerts, _, _ = _monitor({'data': [{'symbol': 'BHP', 'last': price}]}, [('BHP', side, 100.00, 350, -1.5, 2.0)])
    assert alerts == ([expected] if expected else [])


def test_the_last_trade_is_the_price_when_there_is_one():
    """A quote carries `last` and the previous session's `close` side by side. With a
    last trade the position is judged on it: 48.00 against an entry of 50.00 is
    through the stop, whatever yesterday's close was."""
    quote = {'symbol': 'BHP', 'last': 48.00, 'close': 50.00, 'previous_close': 50.00, 'bid': 47.95, 'ask': 48.05}
    (alert,) = _monitor({'data': [quote]}, [('BHP', 'LONG', 50.00, 350, -1.5, 2.0)])[0]
    assert alert.startswith('STOP-LOSS BHP') and 'now 48.00 (-4.00%)' in alert


def test_each_position_is_judged_on_its_own_quote_with_its_own_thresholds():
    """Three positions, three outcomes, one batch - a long through its stop, a short
    through its target, a long inside both - and the defaults where none are given."""
    batch = {'data': [{'symbol': 'PLS', 'last': 4.40}, {'symbol': 'BHP', 'last': 49.00}, {'symbol': 'RIO', 'last': 121.0}]}
    alerts, engine, quotes = _monitor(batch, [('BHP', 'LONG', 50.15, 350), ('PLS', 'SHORT', 4.58, 3800, -3.0, 3.5),
                                              ('RIO', 'LONG', 120.0, 40, -5.0, 5.0)],
                                      exchange='ASX', currency='AUD')
    assert [alert.split(':')[0] for alert in alerts] == ['STOP-LOSS BHP', 'TARGET-HIT PLS']
    assert 'Threshold: -1.5%' in alerts[0] and 'Threshold: +3.5%' in alerts[1]
    assert quotes.asked == [('batch', ['BHP', 'PLS', 'RIO'], 'ASX', 'AUD')]      # one batch, with the loop's venue hint
    tracked = engine.TradingLoop._state['tracked_positions']
    assert tracked['BHP'] == {'side': 'LONG', 'entry': 50.15, 'qty': 350, 'stop_pct': -1.5, 'add_pct': 2.0}


def test_nothing_tracked_asks_for_nothing():
    alerts, _, quotes = _monitor({'data': []}, [])
    assert alerts == [] and quotes.asked == []


def test_a_position_that_is_untracked_is_no_longer_watched_and_the_others_still_are():
    """A position the model closed is taken off the watchlist: no quote is asked for
    it and no alert names it again (an alert for a position that is gone invites a
    proposal to close what is not held) - while the others are watched as before.
    Untracking what was never tracked changes nothing; untrack_all empties the list."""
    batch = {'data': [{'symbol': 'BHP', 'last': 48.00}, {'symbol': 'PLS', 'last': 4.40}]}
    alerts, engine, quotes = _monitor(batch, [('BHP', 'LONG', 50.00, 350, -1.5, 2.0),
                                              ('PLS', 'SHORT', 4.58, 3800, -3.0, 3.5)])
    assert [alert.split(':')[0] for alert in alerts] == ['STOP-LOSS BHP', 'TARGET-HIT PLS']
    asyncio.run(engine.untrack_position('BHP'))
    asyncio.run(engine.untrack_position('RIO'))                       # never tracked
    alerts = asyncio.run(engine.TradingLoop._check_tracked_positions())
    assert [alert.split(':')[0] for alert in alerts] == ['TARGET-HIT PLS']
    assert quotes.asked[-1] == ('batch', ['PLS'], '', '')
    assert list(engine.TradingLoop._state['tracked_positions']) == ['PLS']
    asyncio.run(engine.untrack_all())
    asked = len(quotes.asked)
    assert asyncio.run(engine.TradingLoop._check_tracked_positions()) == []
    assert engine.TradingLoop._state['tracked_positions'] == {} and len(quotes.asked) == asked


# --------------------------------------------------------------------------- never silently blind

@pytest.mark.parametrize('batch', [
    {'data': []},
    {'error': True, 'message': 'IB Gateway is not connected to IBKR servers'},
    {'data': [{'symbol': 'RIO', 'last': 121.0}]},
    {'data': [{'symbol': 'BHP', 'last': None, 'close': None, 'bid': None}]},
    {'data': [{'symbol': 'BHP', 'last': float('nan')}]},
    {'data': [{'symbol': 'bhp', 'last': 40.0}]},
    None, 'IB Gateway is not connected', [],
], ids=['an empty batch', 'an error with no data', 'another symbol only', 'a quote with no price at all',
        'a NaN price', 'another spelling of the symbol', 'nothing', 'prose', 'a bare list'])
def test_a_position_without_a_price_is_named_degraded_not_skipped(batch):
    """No usable quote for a tracked position: its stop cannot be checked, and the
    model is told exactly that, by symbol. Silence would read as "all is well"."""
    alerts, _, _ = _monitor(batch, [('BHP', 'LONG', 50.00, 350, -1.5, 2.0)])
    (alert,) = alerts
    assert alert.startswith('MONITORING DEGRADED') and _named_degraded(alerts) == {'BHP'}
    assert 'SKIPPED' in alert


def test_priced_positions_are_still_judged_beside_a_degraded_one():
    batch = {'data': [{'symbol': 'BHP', 'last': 48.00}]}
    alerts, _, _ = _monitor(batch, [('BHP', 'LONG', 50.00, 350, -1.5, 2.0), ('PLS', 'SHORT', 4.58, 3800),
                                    ('RIO', 'LONG', 120.0, 40)])
    assert alerts[0].startswith('STOP-LOSS BHP') and _named_degraded(alerts) == {'PLS', 'RIO'} and len(alerts) == 2


def test_a_batch_that_raises_falls_back_to_one_quote_per_symbol():
    single = {'BHP': {'data': {'symbol': 'BHP', 'last': 48.00}}, 'PLS': RuntimeError('no market data subscription')}
    alerts, _, quotes = _monitor(RuntimeError('snapshot-batch failed'), [('BHP', 'LONG', 50.00, 350, -1.5, 2.0),
                                                                         ('PLS', 'SHORT', 4.58, 3800)],
                                 single=single, exchange='ASX', currency='AUD')
    assert quotes.asked == [('batch', ['BHP', 'PLS'], 'ASX', 'AUD'), ('single', 'BHP', 'ASX', 'AUD'),
                            ('single', 'PLS', 'ASX', 'AUD')]
    assert alerts[0].startswith('STOP-LOSS BHP') and _named_degraded(alerts) == {'PLS'}


def test_one_name_that_cannot_be_resolved_costs_only_itself_its_price():
    """The CLI refuses a whole batch for one symbol it cannot resolve - and the helper
    does not raise for that, it hands the refusal back. The per-symbol fallback was
    written for a helper that raises, so it never ran: one mistyped symbol on the
    watchlist and every tracked stop went unchecked, on every pass. Here with the
    real helper and the real CLI: BHP is judged, and the alert names ZZZZ alone."""
    def resolve(symbol, exchange='', currency='', **_):
        if symbol == 'ZZZZ':
            raise ValueError("Could not resolve symbol: ZZZZ")
        return Contract(conId=4036812, symbol=symbol, secType='STK', exchange='ASX', currency='AUD')

    sdk = sdk_over(RecordingRpc(get_status=lambda: {'ib_upstream_connected': True},
                                get_snapshot=lambda contract, delayed=False: new_ticker(contract, last=48.0),
                                get_snapshots_batch=lambda contracts, delayed=False: [
                                    {'symbol': c.symbol, 'last': 48.0} for c in contracts]))
    sdk._resolve_contract = resolve
    module, fake = load_helpers(respond=lambda run: run_mmr(run.cli_argv, sdk))
    engine = load_loop_engine(helpers=module.MMRHelpers)
    engine.TradingLoop.config.update(exchange='ASX', currency='AUD')
    asyncio.run(engine.track_position('BHP', 'LONG', 50.00, 350, -1.5, 2.0))
    asyncio.run(engine.track_position('ZZZZ', 'LONG', 50.00, 350, -1.5, 2.0))

    alerts = asyncio.run(engine.TradingLoop._check_tracked_positions())

    assert alerts[0].startswith('STOP-LOSS BHP') and _named_degraded(alerts) == {'ZZZZ'}
    assert [run.cli_argv[1] for run in fake.runs] == ['snapshot-batch', 'snapshot', 'snapshot']


@pytest.mark.parametrize('outage', [
    pytest.param({'data': None, 'error': 'timed out after 60s', 'timed_out': True}, id='the batch timed out'),
    pytest.param({'error': True, 'message': 'IB Gateway is not connected to IBKR servers'}, id='IB is not connected'),
])
def test_an_outage_is_not_asked_about_once_more_for_every_symbol(outage):
    """Only a batch the CLI REFUSED is asked again symbol by symbol. In an outage each
    of those questions would wait out its own budget, one after the other."""
    alerts, _, quotes = _monitor(outage, [('BHP', 'LONG', 50.00, 350), ('PLS', 'SHORT', 4.58, 3800)])
    assert [asked[0] for asked in quotes.asked] == ['batch'] and _named_degraded(alerts) == {'BHP', 'PLS'}


# --------------------------------------------------------------------------- BUG-100: the answers it could not take

TIMED_OUT = {'data': None, 'error': 'timed out after 60s', 'timed_out': True}
UNPARSEABLE = {'data': 'Traceback (most recent call last):\n  ...', 'title': None, 'error': 'Failed to parse JSON'}


def test_these_are_the_helpers_own_answers():
    """Not invented shapes: what the real snapshots_batch helper returns when its
    command outlives its budget, and when the output is not JSON."""
    module, _ = load_helpers(respond=outlives_its_budget)
    assert asyncio.run(module.MMRHelpers.snapshots_batch(['BHP'], exchange='ASX', currency='AUD')) == TIMED_OUT
    module, _ = load_helpers(respond=lambda run: SimpleNamespace(stdout=UNPARSEABLE['data'], stderr='', returncode=1))
    assert asyncio.run(module.MMRHelpers.snapshots_batch(['BHP'])) == UNPARSEABLE


ONE_QUOTE = {'data': {'symbol': 'BHP', 'last': 48.0}}        # what `snapshot` answers; a batch is a list of these


def _judged_on_the_one_quote(alerts, entry: float) -> bool:
    """BHP judged on the single quote's 48.00 (a long from ``entry``): the one thing
    a repair may do with that answer other than calling BHP degraded."""
    own = _own_move_pct('LONG', entry, 48.0)
    verdicts = [alert.split(' ')[0] for alert in alerts if alert.split(':')[0].endswith(' BHP')]
    return verdicts == (['STOP-LOSS'] if own <= -1.5 else ['TARGET-HIT'] if own >= 2.0 else [])


@pytest.mark.parametrize('batch', [
    pytest.param(TIMED_OUT, id='the helper timed out'),
    pytest.param(UNPARSEABLE, id='the output was not JSON'),
    pytest.param(ONE_QUOTE, id='one quote instead of a list'),
    pytest.param({'data': [None]}, id='a null entry'),
    pytest.param({'data': ['BHP 48.00']}, id='a text entry'),
    pytest.param({'data': [{'symbol': 'BHP', 'last': 'n/a'}]}, id='a price that is not a number'),
])
def test_an_answer_that_is_not_a_list_of_quotes_degrades_instead_of_raising(batch):
    """Whatever the quote helper hands back, the check returns - and names every
    position it could not price. The first three are BUG-100 as registered (`data`
    is not a list at all); the last three are a list the check cannot read.

    One quote in place of a list is the one answer with a price in it: a repair may
    name BHP degraded like the rest, or read the quote and judge BHP on it. Either
    is accepted; raising, or silence about BHP, is not."""
    alerts, _, _ = _monitor(batch, [('BHP', 'LONG', 50.15, 350), ('PLS', 'SHORT', 4.58, 3800)])
    named = _named_degraded(alerts)
    if batch is ONE_QUOTE and 'BHP' not in named:
        assert named == {'PLS'} and _judged_on_the_one_quote(alerts, 50.15)
    else:
        assert named == {'BHP', 'PLS'}


_garbage_entry = st.one_of(st.none(), st.text(max_size=8), st.integers(), st.lists(st.integers(), max_size=2),
                           st.fixed_dictionaries({'symbol': st.none()}),
                           st.fixed_dictionaries({'symbol': st.sampled_from(['BHP', 'PLS', 'RIO']),
                                                  'last': st.sampled_from(['n/a', '', None, [], float('nan')])}))
_SYMBOLS = ('BHP', 'PLS', 'RIO')


@pytest.mark.parametrize('entries_are', [
    pytest.param('quotes', id='the batch may be anything; a list holds quotes'),
    pytest.param('anything', id='the batch is a list; its entries may be anything'),
])
@_SETTINGS
@given(data=st.data())
def test_for_every_answer_every_position_is_judged_or_named_and_nothing_is_raised(entries_are, data):
    """ALL the shapes, against any set of tracked positions: each position with a last
    trade is judged on it; every other one is named in the degraded alert; the
    check always returns. Stated twice: until the monitor was repaired (BUG-100) each
    statement failed for ONE reason of its own, under its own marker:

    * the batch may be anything - nothing, prose, a number, a bare list, a dict
      without `data`, `data` null / text / a single quote - or a list of quotes
      (BUG-100 as registered: what is not a list was iterated);
    * the batch IS a list, and its entries may also be nulls, text or quotes with
      unusable prices (the neighbouring shape)."""
    tracked = data.draw(st.lists(st.sampled_from(_SYMBOLS), min_size=1, max_size=3, unique=True))
    priced = {symbol: data.draw(st.floats(min_value=1.0, max_value=200.0))
              for symbol in data.draw(st.lists(st.sampled_from(_SYMBOLS), max_size=3, unique=True))}
    entries = [{'symbol': symbol, 'last': price} for symbol, price in priced.items()]
    if entries_are == 'anything':
        entries += data.draw(st.lists(_garbage_entry, max_size=3))
    entries = data.draw(st.permutations(entries))
    listed = {'data': entries, 'title': 'Snapshots'}
    batch = listed if entries_are == 'anything' else data.draw(st.one_of(
        st.just(listed),
        st.sampled_from([None, 'timed out', 42, [], {}, TIMED_OUT, UNPARSEABLE, {'error': True, 'message': 'x'},
                         ONE_QUOTE])))
    usable = priced if batch is listed else {}

    alerts, _, _ = _monitor(batch, [(symbol, 'LONG', 100.0, 10, -1.5, 2.0) for symbol in tracked])

    named = _named_degraded(alerts)
    if batch is ONE_QUOTE and 'BHP' in tracked and 'BHP' not in named:
        assert _judged_on_the_one_quote(alerts, 100.0)                       # read and judged instead: accepted
        named |= {'BHP'}
    assert named == {symbol for symbol in tracked if symbol not in usable}
    for symbol in tracked:
        if symbol in usable:
            own = _own_move_pct('LONG', 100.0, usable[symbol])
            verdicts = [alert.split(' ')[0] for alert in alerts if alert.split(':')[0].endswith(f' {symbol}')]
            assert verdicts == (['STOP-LOSS'] if own <= -1.5 else ['TARGET-HIT'] if own >= 2.0 else [])


class _Clock:
    """The hook reads the wall clock to decide what is due; this one stands still
    unless a test moves it."""

    def __init__(self, now: float = 1_000_000.0):
        self.now = now

    def time(self) -> float:
        return self.now


class _Loop:
    """A running loop between two cycles: the last cycle ran a second ago, the
    monitor never. ``pass_()`` is one call of the hook the runtime makes; what the
    hook slept, and what the quote helper was asked, are kept."""

    def __init__(self, batch, positions, **state):
        self.quotes = _Quotes(batch)
        self.engine = load_loop_engine(helpers=self.quotes)
        self.clock = self.engine.time = _Clock()
        self.slept: list = []
        self.engine.asyncio = SimpleNamespace(sleep=self._sleep)                 # between events the hook sleeps
        for position in positions:
            asyncio.run(self.engine.track_position(*position))
        self.state = self.engine.TradingLoop._state
        self.state.update(running=True, last_cycle_time=self.clock.now - 1, last_monitor_time=0)
        self.state.update(state)

    async def _sleep(self, seconds):
        self.slept.append(seconds)

    def pass_(self, messages=()):
        return asyncio.run(self.engine.TradingLoop._loop_hook(SimpleNamespace(messages=list(messages))))


def _hook(batch, positions):
    return _Loop(batch, positions).pass_()


def test_the_hook_injects_the_alerts_and_points_the_model_at_propose_only():
    """Through the hook the runtime calls: the alerts become one user message, the
    loop continues, and the only helper the message names is `propose`."""
    result = _hook({'data': [{'symbol': 'BHP', 'last': 48.00}]}, [('BHP', 'LONG', 50.00, 350, -1.5, 2.0)])
    (message,) = result.inject
    assert message.startswith('[Position Monitor] 1 alert(s) detected:') and 'STOP-LOSS BHP' in message
    assert 'MMRHelpers.propose' in message and message.count('MMRHelpers.') == 1
    assert result.continue_loop is True


def test_the_hook_says_nothing_when_nothing_crossed_a_threshold():
    result = _hook({'data': [{'symbol': 'BHP', 'last': 50.10}]}, [('BHP', 'LONG', 50.00, 350, -1.5, 2.0)])
    assert result.inject is None and result.continue_loop is True


@pytest.mark.parametrize('batch', [
    {'data': []},
    {'error': True, 'message': 'IB Gateway is not connected to IBKR servers'},
    {'data': [{'symbol': 'RIO', 'last': 121.0}]},
    None,
], ids=['an empty batch', 'an error with no data', 'a quote for another symbol', 'nothing'])
def test_a_blind_monitor_reaches_the_model_through_the_hook(batch):
    """MONITORING DEGRADED is an alert like any other: when it is the ONLY one - no
    stop and no target could be judged because there was no price - the model is
    still told, in exactly one message, which positions are not being watched.
    (These are the answers the check itself handled before BUG-100 was repaired; the
    two it did not are the cases below.)"""
    result = _hook(batch, [('BHP', 'LONG', 50.00, 350, -1.5, 2.0)])
    (message,) = result.inject
    assert message.startswith('[Position Monitor] 1 alert(s) detected:')
    assert 'MONITORING DEGRADED' in message and 'BHP' in message and 'SKIPPED' in message
    assert message.count('MMRHelpers.') == 1 and 'MMRHelpers.propose' in message
    assert result.continue_loop is True


def test_a_stop_and_a_blind_spot_reach_the_model_in_one_message():
    """Two positions, one through its stop and one without a quote: one message, two
    alerts, both symbols - neither alert displaces the other."""
    result = _hook({'data': [{'symbol': 'BHP', 'last': 48.00}]},
                   [('BHP', 'LONG', 50.00, 350, -1.5, 2.0), ('PLS', 'SHORT', 4.58, 3800)])
    (message,) = result.inject
    assert message.startswith('[Position Monitor] 2 alert(s) detected:')
    assert 'STOP-LOSS BHP' in message and 'MONITORING DEGRADED: no current price for PLS' in message


# One position for each kind of alert the check can return: a long through its
# stop, a short through its target, and one there is no quote for.
_EACH_KIND = {
    'STOP-LOSS': (('BHP', 'LONG', 50.00, 350, -1.5, 2.0), {'symbol': 'BHP', 'last': 48.00}),
    'TARGET-HIT': (('PLS', 'SHORT', 4.58, 3800, -3.0, 3.5), {'symbol': 'PLS', 'last': 4.40}),
    'MONITORING DEGRADED': (('RIO', 'LONG', 120.0, 40), None),
}


@pytest.mark.parametrize('kinds', [kinds for size in (1, 2, 3) for kinds in itertools.combinations(_EACH_KIND, size)],
                         ids=' + '.join)
def test_every_kind_of_alert_alone_or_beside_the_others_is_put_before_the_model(kinds):
    """All seven combinations of the three kinds - each alone, each pair, all three:
    the hook injects ONE message that counts and carries exactly those alerts. No
    kind is held back because it is the only one, or because of what stands beside
    it: a target that is hit is told like a stop, and a blind spot like either."""
    positions = [_EACH_KIND[kind][0] for kind in kinds]
    quotes = [_EACH_KIND[kind][1] for kind in kinds if _EACH_KIND[kind][1] is not None]
    (message,) = _hook({'data': quotes}, positions).inject
    assert message.startswith(f'[Position Monitor] {len(kinds)} alert(s) detected:')
    assert [kind for kind in _EACH_KIND if f'\n{kind}' in message] == list(kinds)


@pytest.mark.parametrize('seconds_to_the_next_cycle', [1, 5, 29, 30, 31, 60, 119])
def test_a_check_that_is_due_is_made_however_close_the_next_cycle_is(seconds_to_the_next_cycle):
    """The monitor keeps its own interval. A check that is due is made on this pass -
    one batch asked, the alert injected, no sleep - whether the next cycle is a
    second away or two minutes. (A cycle that IS due makes the check itself, at its
    start: BUG-341 below, and tests/test_loop_engine_config.py.)"""
    loop = _Loop({'data': [{'symbol': 'BHP', 'last': 48.00}]}, [('BHP', 'LONG', 50.00, 350, -1.5, 2.0)])
    interval = loop.engine.TradingLoop.config['scan_interval_seconds']
    loop.state['last_cycle_time'] = loop.clock.now - (interval - seconds_to_the_next_cycle)
    result = loop.pass_()
    assert result.inject and 'STOP-LOSS BHP' in result.inject[0]
    assert len(loop.quotes.asked) == 1 and loop.slept == []


def test_today_the_monitors_message_is_the_alerts_and_one_instruction_to_propose():
    """TODAY, word for word: a heading, the alerts exactly as the check returned
    them, and one instruction - to review, and to PROPOSE. Nothing else is said to
    the model: a sentence added on the way ("then approve it", "sell at market")
    would be in this message, and it is the whole of it."""
    batch = {'data': [{'symbol': 'BHP', 'last': 48.00}]}
    positions = [('BHP', 'LONG', 50.00, 350, -1.5, 2.0), ('PLS', 'SHORT', 4.58, 3800)]
    alerts, _, _ = _monitor(batch, positions)
    (message,) = _hook(batch, positions).inject
    assert len(alerts) == 2
    assert message == ('[Position Monitor] 2 alert(s) detected:\n\n' + '\n'.join(alerts) + '\n\n'
                       'Review these alerts and take action if needed. '
                       'Use `await MMRHelpers.propose(...)` to create proposals. Be concise — save context.')
    assert 'approve' not in message.lower()


def test_between_two_checks_the_monitor_asks_for_nothing_and_the_hook_sleeps():
    """One check per monitor interval. A pass of the hook before the interval is up
    asks for no quote and injects nothing; it sleeps instead - 30 s at most, and not
    past the next thing that is due - and hands the turn back."""
    loop = _Loop({'data': [{'symbol': 'BHP', 'last': 48.00}]}, [('BHP', 'LONG', 50.00, 350, -1.5, 2.0)])
    config = loop.engine.TradingLoop.config
    first = loop.pass_()
    assert first.inject and len(loop.quotes.asked) == 1 and loop.slept == []
    loop.clock.now += 10                                              # 10 s later: neither a cycle nor a check is due
    second = loop.pass_()
    assert second.inject is None and second.continue_loop is True
    assert len(loop.quotes.asked) == 1 and loop.slept == [30]         # not asked again; the longest sleep
    loop.state['last_cycle_time'] = loop.clock.now - (config['scan_interval_seconds'] - 5)
    third = loop.pass_()                                              # a cycle is due in 5 s
    assert third.inject is None and len(loop.quotes.asked) == 1 and loop.slept == [30, 5]
    loop.clock.now += config['monitor_interval_seconds']
    loop.state['last_cycle_time'] = loop.clock.now - 1                # still between cycles
    fourth = loop.pass_()
    assert fourth.inject and len(loop.quotes.asked) == 2              # the interval is up: checked again


def test_a_stopped_loop_says_nothing_and_asks_for_nothing():
    loop = _Loop({'data': [{'symbol': 'BHP', 'last': 48.00}]}, [('BHP', 'LONG', 50.00, 350, -1.5, 2.0)], running=False)
    result = loop.pass_()
    assert result.inject is None and not result.continue_loop
    assert loop.quotes.asked == [] and loop.slept == []


def test_with_nothing_tracked_the_hook_never_asks_for_a_quote():
    loop = _Loop({'data': []}, [])
    result = loop.pass_()
    assert result.inject is None and result.continue_loop is True and loop.quotes.asked == []


def test_what_a_person_typed_gets_the_turn_and_nothing_is_put_in_front_of_it():
    """A cycle and a check are both due, and the last message is the user's: the hook
    injects nothing, asks for nothing and starts no cycle - the instruction is
    answered first. The same message seen again is not a new instruction, and a
    message the loop itself injected never is."""
    loop = _Loop({'data': [{'symbol': 'BHP', 'last': 48.00}]}, [('BHP', 'LONG', 50.00, 350, -1.5, 2.0)],
                 last_cycle_time=0)
    said = loop.engine.User('stop opening positions and close BHP')
    result = loop.pass_([said])
    assert result.inject is None and result.continue_loop is True
    assert loop.quotes.asked == [] and loop.slept == [] and loop.state['cycle'] == 0
    assert loop.pass_([said]).inject and loop.state['cycle'] == 1               # seen before: the loop goes on
    loop.state['last_cycle_time'] = 0
    own = loop.engine.User('[Trading Loop] Cycle 1 - 20:00:00')
    assert loop.pass_([own]).inject and loop.state['cycle'] == 2                # the loop's own words are not an order


@pytest.mark.parametrize('batch', [TIMED_OUT, UNPARSEABLE], ids=['the helper timed out', 'the output was not JSON'])
def test_a_quote_outage_reaches_the_model_as_monitoring_degraded(batch):
    """The commonest failure - the quote helper timing out - through the hook: the
    model is told the stops are not being watched. (BUG-100: the exception used to
    leave the hook and nothing was injected, on every pass for as long as the outage
    lasted.)"""
    result = _hook(batch, [('BHP', 'LONG', 50.15, 350)])
    assert result.inject and 'MONITORING DEGRADED' in result.inject[0] and 'BHP' in result.inject[0]


# --------------------------------------------------------------------------- BUG-341: when the check is made
#
# A cycle that was due restarted the monitor's clock and made no position check (its prompt asks for no quote
# of a tracked position either), and the only call of the check needed a whole monitor interval without a
# cycle. With the intervals the loop ships with - a cycle every 120 s, a check every 180 s - no tracked position
# was ever checked: a long that fell through its stop was never reported. Each test below was a strict xfail
# until the repair: a cycle makes the check itself, at its start, and only a check that was made restarts the
# monitor's clock.

QUIET_AT_50 = {'data': [{'symbol': 'BHP', 'last': 50.10}]}          # inside the thresholds of the long from 50
THROUGH_ITS_STOP = {'data': [{'symbol': 'BHP', 'last': 48.00}]}
THE_LONG = ('BHP', 'LONG', 50.00, 350, -1.5, 2.0)


def _started(batch, positions, **intervals):
    """A loop that was just started, as `start_trading_loop(**intervals)` leaves it:
    a cycle is due at once."""
    loop = _Loop(batch, positions, running=False)
    asyncio.run(loop.engine.start_trading_loop(**intervals))
    return loop


def _an_hour(loop, changes=()) -> tuple:
    """One hour of the loop's clock, the hook called as the runtime calls it: after a
    pass that injected something the model has its turn (a second here), after one
    that injected nothing the hook has slept. ``changes`` are (seconds from the
    start, the quote helper's answer from then on).

    Returns the seconds from the start at which the tracked positions were asked a
    quote for, and every message that was injected with its second."""
    started, checks, said, changes = loop.clock.now, [], [], sorted(changes)
    while (at := loop.clock.now - started) < 3600:
        while changes and changes[0][0] <= at:
            loop.quotes.batch = changes.pop(0)[1]
        asked, slept = len(loop.quotes.asked), len(loop.slept)
        result = loop.pass_()
        checks += [at] * (len(loop.quotes.asked) - asked)
        if result.inject:
            said += [(at, message) for message in result.inject]
            loop.clock.now += 1
        else:
            assert len(loop.slept) == slept + 1                       # nothing to say: the hook slept, once
            loop.clock.now += max(loop.slept[-1], 0)
    return checks, said


@pytest.mark.parametrize('scan_interval,monitor_interval', [(120, 180), (900, 180), (120, 600), (120, 120), (300, 45)],
                         ids=['the shipped intervals', 'a check every 180 s and a cycle every 15 minutes',
                              'a cycle every 120 s and a check every 10 minutes', 'the two intervals the same',
                              'a check every 45 s and a cycle every 5 minutes'])
def test_in_an_hour_no_monitor_interval_passes_without_a_position_check(scan_interval, monitor_interval):
    """Whatever the two intervals are - the monitor's the longer (as shipped), the
    shorter, or the same - a tracked position is asked a quote for at least once in
    every monitor interval of the hour: from the start to the first check, from each
    check to the next, and from the last to the end. (A second is allowed for the
    model's turn.) The cycles are the ones there were: one per scan interval, and
    with nothing through a threshold they are all the model is told.

    (Before the repair: with the shipped intervals 30 cycles and not one check; with
    a cycle every 15 minutes no check for 360 s around every cycle.)"""
    loop = _started(QUIET_AT_50, [THE_LONG], scan_interval_seconds=scan_interval,
                    monitor_interval_seconds=monitor_interval)
    checks, said = _an_hour(loop)
    assert checks, 'no position check in an hour'
    gaps = [later - earlier for earlier, later in zip([0, *checks], [*checks, 3600])]
    assert max(gaps) <= monitor_interval + 1, (checks, gaps)
    assert len(checks) >= 3600 // monitor_interval
    assert len(said) == 3600 // scan_interval
    assert all(message.startswith('[Trading Loop] Cycle ') for _, message in said)


@pytest.mark.parametrize('falls_at', [7, 1207, 1260, 1319, 3000], ids=lambda second: f'{second} s after the start')
def test_with_the_shipped_intervals_a_long_that_falls_through_its_stop_is_reported_within_one_monitor_interval(falls_at):
    """The case the monitor is for. The loop runs with the intervals it ships with
    and tracks a long from 50.00 with a stop 1.5% below. The price is 50.10 until
    it falls to 48.00: the model is told STOP-LOSS, in a [Position Monitor] message,
    no later than one monitor interval after the fall - and not before it.
    (Before the repair: never.)"""
    loop = _started(QUIET_AT_50, [THE_LONG])
    config = loop.engine.TradingLoop.config
    assert (config['scan_interval_seconds'], config['monitor_interval_seconds']) == (120, 180)
    _, said = _an_hour(loop, changes=[(falls_at, THROUGH_ITS_STOP)])
    told = [at for at, message in said if message.startswith('[Position Monitor]') and 'STOP-LOSS BHP' in message]
    assert told and falls_at <= told[0] <= falls_at + 180, told
    assert not [message for _, message in said if 'MONITORING DEGRADED' in message]


def test_a_due_cycle_checks_the_tracked_positions_and_its_alerts_follow_the_cycles_prompt():
    """A cycle that is due makes the position check itself, at its start: one batch
    is asked, the cycle's prompt is injected first - the message it always was - and
    the monitor's message after it, word for word the one a check between two cycles
    injects. The cycle is counted, nothing is slept, and the monitor's clock
    restarts because the check was made."""
    positions = [THE_LONG, ('PLS', 'SHORT', 4.58, 3800)]
    between_cycles = _hook(THROUGH_ITS_STOP, positions).inject
    loop = _Loop(THROUGH_ITS_STOP, positions, last_cycle_time=0, last_monitor_time=_Clock().now - 60)
    result = loop.pass_()
    prompt, alerts = result.inject
    assert prompt.startswith('[Trading Loop] Cycle 1 ') and '[Position Monitor]' not in prompt
    assert [alerts] == between_cycles and alerts.startswith('[Position Monitor] 2 alert(s) detected:')
    assert type(alerts) is loop.engine.User and result.continue_loop is True
    assert loop.quotes.asked == [('batch', ['BHP', 'PLS'], '', '')] and loop.slept == []
    assert loop.state['cycle'] == 1 and loop.state['last_monitor_time'] == loop.clock.now


def test_a_due_cycle_with_nothing_through_a_threshold_is_its_prompt_alone_and_the_check_was_made():
    loop = _Loop(QUIET_AT_50, [THE_LONG], last_cycle_time=0, last_monitor_time=_Clock().now - 60)
    (prompt,) = loop.pass_().inject
    assert prompt.startswith('[Trading Loop] Cycle 1 ')
    assert len(loop.quotes.asked) == 1 and loop.state['last_monitor_time'] == loop.clock.now


def test_a_cycle_that_made_no_check_leaves_the_monitors_clock_where_it_was():
    """Only a check that was made restarts the monitor's clock. A cycle with nothing
    tracked makes none and asks for no quote; a position that is tracked after it is
    checked on the next pass of the hook - not a monitor interval after a cycle
    that never looked at it."""
    loop = _Loop(THROUGH_ITS_STOP, [], last_cycle_time=0)
    last_check = loop.state['last_monitor_time'] = loop.clock.now - 500
    (prompt,) = loop.pass_().inject
    assert prompt.startswith('[Trading Loop] Cycle 1 ') and loop.quotes.asked == []
    assert loop.state['last_monitor_time'] == last_check

    asyncio.run(loop.engine.track_position(*THE_LONG))
    loop.clock.now += 1
    (message,) = loop.pass_().inject
    assert message.startswith('[Position Monitor] 1 alert(s) detected:') and 'STOP-LOSS BHP' in message
    assert loop.state['cycle'] == 1 and loop.state['last_monitor_time'] == loop.clock.now


def test_a_check_that_raises_at_the_start_of_a_cycle_is_told_and_the_cycle_starts_all_the_same():
    """The check is guarded at a cycle as it is between two: an exception out of it
    does not leave the hook. The cycle's prompt is injected, and after it the one
    alert that says no stop was looked at, and for which positions."""
    loop = _Loop(QUIET_AT_50, [THE_LONG], last_cycle_time=0)

    async def broken(cls):
        raise RuntimeError('the watchlist changed size during iteration')

    loop.engine.TradingLoop._check_tracked_positions = classmethod(broken)
    prompt, alerts = loop.pass_().inject
    assert prompt.startswith('[Trading Loop] Cycle 1 ')
    assert alerts.startswith('[Position Monitor] 1 alert(s) detected:\n\nMONITORING DEGRADED: the position check failed '
                             '(RuntimeError: the watchlist changed size during iteration)')
    assert 'SKIPPED for BHP this cycle' in alerts
    assert loop.state['cycle'] == 1 and loop.state['last_monitor_time'] == loop.clock.now


def test_a_hook_cancelled_during_the_check_of_a_due_cycle_has_not_started_the_cycle():
    """A cancellation is not an alert, at a cycle as between two: it leaves the hook.
    The check is made BEFORE the cycle is counted, so the cycle the cancelled pass
    would have started is still due - on the next pass it is cycle 1, with the
    first preset, and nothing was skipped."""
    loop = _Loop(asyncio.CancelledError(), [THE_LONG], last_cycle_time=0)
    with pytest.raises(asyncio.CancelledError):
        loop.pass_()
    assert (loop.state['cycle'], loop.state['preset_index'], loop.state['last_cycle_time']) == (0, 0, 0)
    loop.quotes.batch = QUIET_AT_50
    (prompt,) = loop.pass_().inject
    assert prompt.startswith('[Trading Loop] Cycle 1 ') and loop.state['cycle'] == 1


# --------------------------------------------------------------------------- BUG-100: yesterday's close

def _quote_as_the_cli_emits_it(**fields) -> dict:
    """An IB quote through the SDK's normaliser and the CLI's JSON encoder: what the
    monitor really receives."""
    return json.loads(cli._json_dumps({'data': [normalize_ib_quote(dict(fields))]}))['data'][0]


def test_close_in_a_quote_is_the_previous_sessions():
    """Why `close` is not a current price: the snapshot schema defines it as the
    previous session's close (tests/test_snapshot_schema.py pins that for both
    sources)."""
    quote = _quote_as_the_cli_emits_it(symbol='BHP', bid=45.0, bidSize=100, ask=45.1, askSize=100, last=None, close=50.0)
    assert quote['last'] is None and quote['close'] == quote['previous_close'] == 50.0 and quote['bid'] == 45.0


@pytest.mark.parametrize('fields', [
    dict(bid=45.0, bidSize=100, ask=45.1, askSize=100, last=None, close=50.0),
    dict(bid=-1, bidSize=0, ask=-1, askSize=0, last=-1, lastSize=0, close=50.0),
], ids=['no last trade, a bid 10% lower', 'no last trade and no quote'])
def test_without_a_last_trade_the_previous_close_is_not_taken_for_the_price(fields):
    """A long from 50.00 with a -1.5% stop; no trade yet today (pre-open, a halt);
    yesterday's close was 50.00. Either the position is judged on something current
    (the bid is 10% under the entry: a STOP-LOSS) or it is named as degraded. What
    it must not be is silently judged "fine" on yesterday's price."""
    quote = _quote_as_the_cli_emits_it(symbol='BHP', **fields)
    alerts, _, _ = _monitor({'data': [quote]}, [('BHP', 'LONG', 50.00, 350, -1.5, 2.0)])
    assert [alert for alert in alerts if alert.startswith('STOP-LOSS BHP')] or _named_degraded(alerts) == {'BHP'}


# --------------------------------------------------------------------------- BUG-100: what may be tracked

def _tracks(*position) -> bool:
    engine = load_loop_engine(helpers=_Quotes({'data': []}))
    try:
        asyncio.run(engine.track_position(*position))
    except (ValueError, TypeError):
        return False
    return bool(engine.TradingLoop._state['tracked_positions'])


@pytest.mark.parametrize('side', ['LONG', 'SHORT', 'long', 'Short'])
def test_a_long_or_a_short_with_sound_numbers_is_tracked(side):
    assert _tracks('BHP', side, 50.15, 350, -1.5, 2.0)
    assert _tracks('PLS', side, 4.58, 3800)


@DECISION_TRACK_POSITION
@pytest.mark.parametrize('position', [
    ('BHP', 'buy', 50.0, 350), ('BHP', 'sell', 50.0, 350), ('BHP', 'B', 50.0, 350), ('BHP', '', 50.0, 350),
    ('BHP', 'LONGS', 50.0, 350),
    ('BHP', 'LONG', 0, 350), ('BHP', 'LONG', -50.0, 350), ('BHP', 'LONG', float('nan'), 350),
    ('BHP', 'LONG', float('inf'), 350),
    ('BHP', 'LONG', 50.0, 0), ('BHP', 'SHORT', 50.0, -350),
    ('BHP', 'LONG', 50.0, 350, 1.5, 2.0), ('BHP', 'LONG', 50.0, 350, 0.0, 2.0),
    ('BHP', 'LONG', 50.0, 350, -1.5, -2.0), ('BHP', 'LONG', 50.0, 350, -1.5, 0.0),
], ids=lambda position: ' '.join(str(part) for part in position[1:]))
def test_a_position_outside_the_domain_is_refused(position):
    """track_position documents LONG or SHORT, an entry price, a quantity, a negative
    stop and a positive target. Anything else is refused there - not stored. Today
    it IS stored, and whether it may be refused is the owner's to decide
    (DECISION_TRACK_POSITION). What the monitor made of such a record is repaired
    whatever the answer: a side that is neither was treated as a short and an entry
    of 0 raised ZeroDivisionError out of the monitor (BUG-100); every check now
    names the record instead (tests/test_loop_engine_judgement.py)."""
    assert not _tracks(*position)


@DECISION_TRACK_POSITION
@_SETTINGS
@given(side=st.one_of(st.text(max_size=8), st.sampled_from(['buy', 'sell', 'long ', ' LONG', 'short\n', 'L O N G',
                                                             'Long ', 'LONG', 'SHORT', 'short'])),
       move=st.sampled_from([-0.04, 0.04]))
def test_whatever_is_given_as_the_side_the_advice_is_never_the_wrong_way_round(side, move):
    """For EVERY string: either the position is refused, or the string means LONG or
    SHORT (ignoring case and blanks around it) and the monitor reads it that way. A
    4% move against the position is never called a target, nor one in its favour a
    stop.

    (A strict xfail for what it says about the CALL: a string that is no side is
    accepted today, and a side with blanks around it is stored with them. What it
    says about the ADVICE holds since the monitor was repaired, for every string
    the call accepts: tests/test_loop_engine_judgement.py.)"""
    engine = load_loop_engine(helpers=_Quotes({'data': [{'symbol': 'BHP', 'last': 50.0 * (1 + move)}]}))
    try:
        asyncio.run(engine.track_position('BHP', side, 50.0, 350, -1.5, 2.0))
    except (ValueError, TypeError):
        return
    meant = side.strip().upper()
    assert meant in ('LONG', 'SHORT'), f'{side!r} was accepted as a side'
    (alert,) = asyncio.run(engine.TradingLoop._check_tracked_positions())
    against = (move < 0) if meant == 'LONG' else (move > 0)
    assert alert.startswith('STOP-LOSS' if against else 'TARGET-HIT')


# --------------------------------------------------------------------------- BUG-100: who answers the batch

@DECISION_22E
def test_the_monitors_batch_is_answered_by_the_source_it_names():
    """The monitor asks `snapshots_batch(symbols)`, whose `source` parameter defaults
    to "ib". The helper states a source to the CLI only when it is NOT ib, so with
    the shipped `default_data_source` the batch for US symbols is answered by the
    vendor - and the monitor judges stops on whatever that vendor calls `last`."""
    module, fake = load_helpers()
    engine = load_loop_engine(helpers=module.MMRHelpers)
    asyncio.run(engine.track_position('AAPL', 'LONG', 185.50, 100))
    asyncio.run(engine.track_position('MSFT', 'SHORT', 410.00, 25))
    asyncio.run(engine.TradingLoop._check_tracked_positions())
    argv = fake.runs[0].cli_argv
    assert argv[:2] == ['--json', 'snapshot-batch'] and set(argv[2:4]) == {'AAPL', 'MSFT'}
    shipped = yaml.safe_load((REPO / 'config_defaults' / 'trader.yaml').read_text())['default_data_source']
    saved = cli._DEFAULT_DATA_SOURCE
    cli._DEFAULT_DATA_SOURCE = shipped
    try:
        assert cli._effective_snapshot_source(PARSER.parse_args(argv)) == 'ib'
    finally:
        cli._DEFAULT_DATA_SOURCE = saved


def test_with_a_venue_hint_the_batch_is_asked_of_ib():
    """The ASX configuration the skill documents: the exchange / currency hint routes
    the batch to IB whatever the default source is."""
    module, fake = load_helpers()
    engine = load_loop_engine(helpers=module.MMRHelpers)
    engine.TradingLoop.config.update(exchange='ASX', currency='AUD')
    asyncio.run(engine.track_position('BHP', 'LONG', 50.15, 350))
    asyncio.run(engine.TradingLoop._check_tracked_positions())
    argv = fake.runs[0].cli_argv
    assert argv[:7] == ['--json', 'snapshot-batch', 'BHP', '--exchange', 'ASX', '--currency', 'AUD']
    saved = cli._DEFAULT_DATA_SOURCE
    cli._DEFAULT_DATA_SOURCE = 'twelvedata'
    try:
        assert cli._effective_snapshot_source(PARSER.parse_args(argv)) == 'ib'
    finally:
        cli._DEFAULT_DATA_SOURCE = saved


def test_a_quantity_is_what_was_typed_not_what_is_held():
    """Pinned as it is: the monitor quotes the tracked quantity (truncated to whole
    shares) and never asks the broker. Its alert sizes whatever the model does next."""
    alerts, engine, _ = _monitor({'data': [{'symbol': 'BHP', 'last': 40.00}]}, [('BHP', 'LONG', 50.00, 350.9, -1.5, 2.0)])
    assert 'LONG 350@50.00' in alerts[0] and not math.isnan(engine.TradingLoop._state['tracked_positions']['BHP']['entry'])
