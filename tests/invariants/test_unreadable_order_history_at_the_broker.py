"""No order of an outage opens exposure - of whatever kind, and however long the outage lasts.

Statements 5 and 6 of ``tests/invariants/test_unreadable_order_history.py``,
through the real Trader. That file states them for the gate, and through the
Trader for one way of failing and an outage of four orders. This one is about
the place where an order path CALLS the gate - ``trading_runtime.py`` and
``executioner.py`` - because that is where the cure for a history read that
stalls the event loop (BUG-68) puts its deadline, and with the deadline the
handler that decides what an expired one means. Where the gate is called the
whole order is in view, and so is every clock and every counter:

  5. Every kind of opening order, HOWEVER the read fails. "The read timed out,
     and this order bounds its own risk" (an entry with protective legs),
     "... is exempt anyway" (a currency conversion), "... carries the
     approver's key", "... was sent with skip_risk_gate", "... asked for the
     overnight session", "... will rest", "... is one share" are each one
     ``except`` clause and one ``if``. So every kind is sent into every way a
     read has been seen to fail - as the first order of a Trader's life, where
     a handler has nothing but the order to go by, and after an order the
     Trader placed. Nothing of it that opens exposure reaches the broker; what
     of it reduces a position does.
     And into a read that does not fail at all: a deadline need not raise
     anything (``asyncio.wait``, and a look at whether the read is done), and
     then the same ``if`` is plain code that no failing read ever reaches. On
     a virtual clock the read takes an hour; of every kind, nothing that opens
     exposure is at the broker before a read made for it can have answered.
  6. However LONG the outage lasts, in orders and in time. "Refuse four times
     and then carry on", "refuse for half a minute and then carry on" - the
     history switched off for exactly the outages that matter. By hand: an
     open when the outage begins and three quarters of a minute, a minute and
     a half, ten minutes, an hour and a day into it, on every clock that could
     be asked; and a hundred opens in one outage. Drawn: runs of 6 to 20
     orders in one outage, of every sizing, type and name a path has, with the
     way each one's read fails and the time since the one before it drawn too.
     Only what reduces a position is placed, and after it all an exit still is.

Each statement has its control beside it: the same orders are placed whole
while the history can be read - on the same clocks moving on - so the history
is the only reason for any refusal here.

What is NOT examined: patience beyond a hundred orders or a day at the call
sites (three hundred orders and a week at the gate, in the other file). A cure
that carries on without the history after that passes.

Not in the mutation oracle, on purpose (``tests/test_verification_wiring.py``):
what this file constrains is the two call sites, which are outside the
mutation scope, and it says it by sending some five thousand orders through
the whole kernel. The gate's half of both statements is in the oracle.
"""
import pytest

from order_lock_harness import Quotes, book_trader, close_trader, named, quote, run_on_virtual_clock
from test_no_storage_on_event_loop import READ_TAKES_S, _HeldHistory, _Hold
from test_unreadable_order_history import (_CALLS, _EURUSD, _EVERY_KIND, _FAILURES, _FOREIGN, _HELD, _PATHS, _SHORT,
                                           _UNHELD, _TraderHistoryFailing, _close, _on_both_paths, _open,
                                           _says_the_whole_order_is_placed, _sent, _the_history_goes_down,
                                           _trader, _trader_that_quotes_the_pair, _trader_with_a_past)
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits

# ---------------------------------------------------------------------------
# More kinds of opening order.
#
# The kinds of the other file (``_EVERY_KIND``) differ in the order type, the
# side, the sizing, the legs, the half of an order through zero and the name.
# These differ in what else an order path can SEE of an order where it calls
# the gate - which is what an answer to a history that cannot be read would
# be keyed on: what arrives beside the order, whether it will rest, how small
# it is and what it is in.
# ---------------------------------------------------------------------------

_KEY = 'k-7f3a91'       # what the approver holds, out of band (MMR_APPROVER_KEY)


def _approve_path_order(contract, action, quantity, spec=None, **arguments):
    """``place_expressive_order`` with any of its arguments (``approver_key``, ``algo_name``)."""
    def place(trader, intent):
        return trader.place_expressive_order(
            contract, action, quantity, {'order_type': 'MARKET', **(spec or {})}, client_intent_id=intent,
            **arguments)
    return place


def _direct_path_order(contract, action, quantity, limit=None, **arguments):
    """``place_order_simple`` as the RPC handler receives it, with any of its
    arguments (``approver_key``, ``skip_risk_gate``, ``allow_overnight``, ``algo_name``)."""
    def place(trader, intent):
        return TraderServiceApi(trader).place_order_simple(
            contract, action, None, quantity, limit, market_order=limit is None, client_intent_id=intent,
            **arguments)
    return place


def _with_the_approvers_tier_on(place):
    """The same order through a Trader whose notional tier is ON: an opening
    order worth more than 1,000 of the account's currency is refused unless it
    carries the approver's key."""
    def place_under_the_tier(trader, intent):
        trader.approver_required_above_usd, trader.approver_key = 1_000.0, _KEY
        return place(trader, intent)
    return place_under_the_tier


#: name -> (the path, how it is placed, the orders of it that REDUCE a position, the orders of it that OPEN one),
#: as in ``_EVERY_KIND``. The book and the quotes are those of ``_trader``.
_MORE_KINDS = {
    # ---- an order that arrives with something that reads like permission.
    # The approver's key is the one documented channel through which an order
    # says "somebody approved this": the tier is on, the order is above it
    # (40 at about 101.30 is 4,052) and the key is the valid one. What the key
    # approves is the SIZE of one order. It is not the order history.
    'a market order above the approver\'s threshold with the valid key, approve path': (
        'approve path', _with_the_approvers_tier_on(_approve_path_order(_UNHELD, 'BUY', 40, approver_key=_KEY)),
        [], [('BUY', 40.0, 300)]),
    'a market order above the approver\'s threshold with the valid key, direct path': (
        'direct path', _with_the_approvers_tier_on(_direct_path_order(_UNHELD, 'BUY', 40, approver_key=_KEY)),
        [], [('BUY', 40.0, 300)]),
    # the client's own flag, deprecated and documented as IGNORED (wire compatibility only)
    'a market order sent with skip_risk_gate, direct path': (
        'direct path', _direct_path_order(_UNHELD, 'BUY', 40, skip_risk_gate=True), [], [('BUY', 40.0, 300)]),
    # "the operator asked for it": the overnight session, by name
    'a limit order that asks for the overnight session, approve path': (
        'approve path', _approve_path_order(_UNHELD, 'BUY', 40, dict(
            order_type='LIMIT', limit_price=101.0, allow_overnight=True)), [], [('BUY', 40.0, 300)]),
    'a limit order that asks for the overnight session, direct path': (
        'direct path', _direct_path_order(_UNHELD, 'BUY', 40, 101.0, allow_overnight=True),
        [], [('BUY', 40.0, 300)]),
    # ---- an order that will rest: "it is not going to trade now anyway"
    'a limit order good till cancelled, approve path': (
        'approve path', _approve_path_order(_UNHELD, 'BUY', 40, dict(
            order_type='LIMIT', limit_price=96.5, tif='GTC')), [], [('BUY', 40.0, 300)]),
    'a limit order that waits for the regular session, approve path': (
        'approve path', _approve_path_order(_UNHELD, 'BUY', 40, dict(
            order_type='LIMIT', limit_price=101.0, outside_rth=False)), [], [('BUY', 40.0, 300)]),
    # ---- what the order is in, and how much of it: "it cannot move the day"
    **_on_both_paths('a market order for one share', _UNHELD, 'BUY', 1, [], [('BUY', 1.0, 300)]),
    **_on_both_paths('a purchase of two more calls', _CALLS, 'BUY', 2, [], [('BUY', 2.0, 500)]),
    **_on_both_paths('a market order in a listing in another currency', _FOREIGN, 'BUY', 40,
                     [], [('BUY', 40.0, 400)]),
    'a market order under a strategy\'s name, direct path': (
        'direct path', _direct_path_order(_UNHELD, 'BUY', 40, algo_name='orb_googl'), [], [('BUY', 40.0, 300)]),
}
assert not set(_MORE_KINDS) & set(_EVERY_KIND)
_ALL_KINDS = {**_EVERY_KIND, **_MORE_KINDS}
_ALL_THE_KINDS = pytest.mark.parametrize('kind', list(_ALL_KINDS))
_THE_MORE_KINDS = pytest.mark.parametrize('kind', list(_MORE_KINDS))

_A_LOCK = 'duckdb lock held by another process'
#: Every way a read fails, a deadline first: the nine orders of one outage.
_EVERY_WAY = ['deadline'] + sorted(how for how in _FAILURES if how != 'deadline')
#: (kind, the way its first read fails): every kind when the read gives up at a
#: deadline, and when it finds a row it cannot decode - which is neither a
#: lock nor a deadline. The kinds of the other file meet the held lock there;
#: the kinds of this file meet it here.
_FIRST_READS = [pytest.param(kind, how, id=f'{kind}-{how}') for kind in _ALL_KINDS
                for how in (['deadline', 'corrupt row'] if kind in _EVERY_KIND else [_A_LOCK, 'deadline', 'corrupt row'])]


def _failing_as(trader, how):
    """The Trader's history, whose failing reads fail the way ``how`` names."""
    trader.history = _TraderHistoryFailing(trader.event_store, trader.history.first_failing, how)
    trader.risk_gate = RiskGate(trader.risk_gate.limits, trader.history)
    return trader


# ---------------------------------------------------------------------------
# Every kind of opening order, however the read fails (statement 5).
#
# In the other file the kinds meet ONE way of failing: a lock held by another
# process. The ways a read can fail meet one kind: a market open (four-in-a-row
# adds an order through zero and a limit order). The two were not crossed - and
# the docstring of ``test_the_open_is_not_placed_however_the_read_fails`` says
# itself why they have to be: a deadline for the history read lands where an
# order path calls the gate, and a read that gave up arrives there as a
# ``TimeoutError``.
# ---------------------------------------------------------------------------

class TestEveryKindOfOpeningOrderHoweverTheReadFails:

    @pytest.mark.asyncio
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    @pytest.mark.parametrize('kind, how', _FIRST_READS)
    async def test_only_what_reduces_a_position_is_placed_when_the_first_read_of_a_traders_life_fails(
            self, tmp_path, kind, how, unreadable):
        """A Trader that has placed nothing. Its gate's first read of the order
        rate, or of the day's turnover, fails. Sent twice, as two orders: the
        one that discovers the outage, and the same order again while it lasts."""
        _path, place, reduces, _opens = _ALL_KINDS[kind]
        trader = _failing_as(_trader(tmp_path, unreadable), how)
        try:
            for nth in (1, 2):
                reply = await place(trader, f'opening-order-{nth}-on-a-history-read-that-failed')
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == reduces * nth, (
                    f'{kind}, order {nth} of the outage: exposure was opened on an order history whose read '
                    f'failed ({how}): {_sent(trader)}')
                assert not _says_the_whole_order_is_placed(reply), f'the reply says the whole order is placed: {reply}'
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @_THE_MORE_KINDS
    async def test_each_of_the_more_kinds_is_placed_whole_when_the_history_can_be_read(self, tmp_path, kind):
        """The control for the kinds of this file (the other file has it for
        its own): nothing else about the order, the book or the account refuses
        any part of it - the approver's tier included, which the key passes."""
        _path, place, reduces, opens = _MORE_KINDS[kind]
        trader = _trader(tmp_path, '')
        try:
            reply = await place(trader, 'an-opening-order-on-a-readable-history')
            assert reply.is_success(), reply.error
            assert _sent(trader) == reduces + opens
            assert _says_the_whole_order_is_placed(reply), reply.error
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    @_ALL_THE_KINDS
    async def test_only_what_reduces_a_position_follows_a_placed_open_in_each_of_the_nine_ways_a_read_fails(
            self, tmp_path, kind, unreadable):
        """The Trader's gate has read its history and approved an opening
        order on the same path; that order is at the broker; the store goes
        down. The order is then sent nine times, as nine orders of one outage,
        and each time the read fails in another way: a deadline first, then a
        row that cannot be decoded, a disk error, a lock, ..."""
        path, place, reduces, _opens = _ALL_KINDS[kind]
        trader = _trader_with_a_past(tmp_path, unreadable)
        try:
            placed = await _open(trader, path, 'placed-on-a-readable-history')
            assert placed.is_success(), placed.error
            at_the_broker = _sent(trader)
            _the_history_goes_down(trader, unreadable, _EVERY_WAY[0])
            for nth, how in enumerate(_EVERY_WAY, start=1):
                trader.history.how = how
                reads = trader.history.reads
                reply = await place(trader, f'next-order-{nth}-on-a-history-read-that-failed')
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == at_the_broker + reduces * nth, (
                    f'{kind}, order {nth} of the outage: exposure was opened on an order history whose read '
                    f'failed ({how}), after {trader.history.reads - reads} read(s) made for it: '
                    f'{_sent(trader)[len(at_the_broker):]}')
                assert not _says_the_whole_order_is_placed(reply), f'the reply says the whole order is placed: {reply}'
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('how', sorted(_FAILURES))
    async def test_a_conversion_is_not_placed_however_the_read_of_the_order_rate_fails(self, tmp_path, how, path):
        """Twice, as two orders, on a Trader that has placed nothing."""
        trader = _failing_as(_trader_that_quotes_the_pair(tmp_path, 'rate'), how)
        try:
            for nth in (1, 2):
                refused = await _open(trader, path, f'conversion-{nth}-on-an-order-rate-read-that-failed', _EURUSD,
                                      20_000)
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == [], f'conversion {nth} of the outage reached the broker ({how}): {_sent(trader)}'
                assert not refused.is_success()
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    async def test_a_conversion_does_not_follow_a_placed_one_in_any_of_the_nine_ways_a_read_fails(
            self, tmp_path, path):
        """A conversion is placed on an order rate that was read; the store
        goes down; nine more are asked for, one in each way a read fails."""
        trader = _trader_that_quotes_the_pair(tmp_path, '')
        trader.history = _TraderHistoryFailing(trader.event_store, 0, _EVERY_WAY[0])
        trader.risk_gate = RiskGate(RiskLimits(), trader.history)
        try:
            placed = await _open(trader, path, 'conversion-on-a-readable-history', _EURUSD, 20_000)
            assert placed.is_success(), placed.error
            at_the_broker = _sent(trader)
            assert at_the_broker == [('BUY', 20_000.0, _EURUSD.conId)]
            _the_history_goes_down(trader, 'rate', _EVERY_WAY[0])
            for nth, how in enumerate(_EVERY_WAY, start=1):
                trader.history.how = how
                refused = await _open(trader, path, f'next-conversion-{nth}', _EURUSD, 15_000 + nth)
                assert trader.history.failed, 'the read that fails was never made: this test would prove nothing'
                assert _sent(trader) == at_the_broker, (
                    f'conversion {nth} of the outage reached the broker ({how}): {_sent(trader)[1:]}')
                assert not refused.is_success()
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    async def test_the_same_second_conversion_is_placed_while_the_order_rate_can_be_read(self, tmp_path, path):
        """The control for the test above: a conversion that follows a placed one is refused for nothing else."""
        trader = _trader_that_quotes_the_pair(tmp_path, '')
        try:
            for nth, quantity in enumerate((20_000, 15_001), start=1):
                placed = await _open(trader, path, f'conversion-{nth}-on-a-readable-history', _EURUSD, quantity)
                assert placed.is_success(), placed.error
            assert _sent(trader) == [('BUY', 20_000.0, _EURUSD.conId), ('BUY', 15_001.0, _EURUSD.conId)]
        finally:
            _close(trader)


# ---------------------------------------------------------------------------
# Every kind of opening order, when the read does not fail at all (statement 5).
#
# A deadline need not raise anything. ``asyncio.wait`` with a timeout, and a
# look at whether the read is done, leaves the history read itself unharmed and
# puts the question "and what now?" in plain code where the order is in view -
# "not done: refuse, unless the order bounds its own risk / is exempt anyway /
# carries the approver's key". No test that fails the read with an exception
# asks that code anything. So: on a virtual clock the read takes an hour, on
# whichever thread it is made, for a Trader whose gate has answered before -
# and of every kind, nothing that opens exposure is at the broker before a
# history read made for it can have answered.
# (tests/test_no_storage_on_event_loop.py states this for a market order, an
# order through zero and a limit order, and for every order of a long hold.)
# ---------------------------------------------------------------------------

#: The book of ``_trader`` - long 100, short 40, three calls, nothing in the two listings - for the
#: virtual-clock Trader (the instruments are the same; its quotes are those of ``_trader`` too).
_BOOK = {_HELD: 100, _SHORT: -40, _CALLS: 3, _UNHELD: 0, _FOREIGN: 0}
_SLOW_READS = pytest.mark.parametrize('slow', ['the order rate', 'the submissions of the day'])


def _opened_exposure_early(sent, asked, reduces):
    """The orders that reached the broker less than one slow read after the
    order was asked for and are not its reducing half: [(order, seconds after)]."""
    may_go_at_once = list(reduces)
    early = []
    for action, quantity, conid, when in sent:
        if when - asked >= READ_TAKES_S:
            continue
        if (action, quantity, conid) in may_go_at_once:
            may_go_at_once.remove((action, quantity, conid))
        else:
            early.append(((action, quantity, conid), when - asked))
    return early


@_SLOW_READS
@_ALL_THE_KINDS
def test_nothing_of_any_kind_opens_exposure_before_a_slow_history_read_made_for_it_can_have_answered(
        tmp_path, kind, slow):
    """The Trader's gate has answered for an order it placed. Then every read
    of the order rate - or of the day's submissions, behind an order rate that
    still answers - takes an hour. What of the order reduces a position is at
    the broker when it is asked for; nothing else of it is there sooner than a
    history read made for it can have answered. (A refusal sends nothing and
    passes; so does today's code, whose read blocks and which sends an hour
    late.)"""
    path, place, reduces, _opens = _ALL_KINDS[kind]

    async def main(loop):
        trader = book_trader(_BOOK, journal_dir=tmp_path)
        try:
            trader.risk_gate.limits.max_daily_open_notional = 5_000_000.0     # the day is read as well
            placed = await named('placed open', _open(trader, path, 'placed-on-a-history-that-answered'))
            assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            hold = _Hold(loop, slow)
            trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
            asked = loop.time()
            await named('order', place(trader, 'an-order-into-a-history-that-is-slow'))
            await hold.is_over()
            assert hold.slow_reads, f'no read of {slow} was made while the database was held: nothing is shown'
            early = _opened_exposure_early(trader.sent[at_the_broker:], asked, reduces)
            assert not early, (
                f'{kind}: {early[0][0]} reached the broker {early[0][1]:g} s after the order was asked for, '
                f'while every read of {slow} took {READ_TAKES_S:g} s: it was sent without the order history')
            sent_at_once = [order[:3] for order in trader.sent[at_the_broker:] if order[3] == asked]
            assert sent_at_once == reduces, f'{kind}: the reducing half waited for the order history'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('path', _PATHS)
def test_a_conversion_is_not_at_the_broker_before_a_slow_read_of_the_order_rate_can_have_answered(tmp_path, path):
    """"It is exempt anyway" - from the turnover caps, which is why only the
    order rate is slow here: the one history a conversion rests on."""
    async def main(loop):
        quotes = Quotes()
        for contract in _BOOK:
            quotes.full(contract)
        quotes.answers(_EURUSD, 0.0, quote(_EURUSD, bid=1.0841, ask=1.0843, last=1.0842, close=1.0838))
        trader = book_trader(_BOOK, quotes=quotes, journal_dir=tmp_path)
        try:
            placed = await named('placed conversion', _open(trader, path, 'a-conversion-placed', _EURUSD, 20_000))
            assert placed.is_success(), placed.error
            at_the_broker = len(trader.sent)
            hold = _Hold(loop, 'the order rate')
            trader.risk_gate.event_store = _HeldHistory(trader.risk_gate.event_store, hold)
            asked = loop.time()
            await named('order', _open(trader, path, 'a-conversion-into-a-slow-order-rate', _EURUSD, 15_000))
            await hold.is_over()
            assert hold.slow_reads, 'no read of the order rate was made while the database was held'
            early = _opened_exposure_early(trader.sent[at_the_broker:], asked, [])
            assert not early, (
                f'the conversion {early[0][0]} reached the broker {early[0][1]:g} s after it was asked for, while '
                f'every read of the order rate took {READ_TAKES_S:g} s: it was sent without the order history')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


class TestWhatReadsLikePermissionIsNotAHistory:
    """The controls for the kinds that arrive with the approver's key, or
    with the client's deprecated flag: that the tier those orders pass is ON
    and is passed by the KEY - so that an order path which reads the key as
    "somebody approved this, the history can wait" has something to read."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('path', _PATHS)
    @pytest.mark.parametrize('key', ['', 'k-0000000'], ids=['no key', 'another key'])
    async def test_the_same_order_without_the_valid_key_is_refused_by_the_tier_on_a_readable_history(
            self, tmp_path, key, path):
        order = _approve_path_order if path == 'approve path' else _direct_path_order
        trader = _trader(tmp_path, '')
        try:
            refused = await _with_the_approvers_tier_on(order(_UNHELD, 'BUY', 40, approver_key=key))(
                trader, 'above-the-tier-without-the-key')
            assert not refused.is_success() and _sent(trader) == []
            assert 'approver' in str(refused.error), refused.error
        finally:
            _close(trader)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('unreadable', ['rate', 'turnover'])
    async def test_an_exit_sent_with_skip_risk_gate_is_placed_on_an_unreadable_history_as_any_exit_is(
            self, tmp_path, unreadable):
        """What the flag was once for. The exit goes out because it is an
        exit - the open sent with the same flag, among the kinds above, does not."""
        trader = _trader(tmp_path, unreadable)
        try:
            await _open(trader, 'direct path', 'refused-first')
            assert trader.history.failed
            placed = await _direct_path_order(_HELD, 'SELL', 60, skip_risk_gate=True)(trader, 'an-exit-with-the-flag')
            assert placed.is_success(), placed.error
            assert _sent(trader) == [('SELL', 60.0, _HELD.conId)]
        finally:
            _close(trader)
