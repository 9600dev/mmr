"""The quote a fixture hands to an order path says when it was received and of
what type - and says it at the moment it is read.

``tests/quote_support.py`` is two lines of statement (``live_now``) and two
ways to make it at each read (``read_live``, ``live_at_each_read``). This file
holds it to the rule the statement is for.

THE RULE is the owner's decision 7 of 2026-12-13 (BUG-64), in the order the
plan writes its clauses down for the function that will carry it: a quote may
size or value an order that OPENS exposure only if

  1. it states a receive time that can be read as an instant (a naive
     datetime cannot: "unknown age refuses");
  2. that instant is not more than 2 s ahead of the judging clock;
  3. it is not more than the bound (60 s by default) behind it;
  4. it is after any market-data loss on record;
  5. IBKR reported the quote as LIVE data (type 1); no type reported is not
     live;
  6. no halt is reported.

It is restated here, in ``why_not_usable``, from those words. No production
function is imported for it: none exists yet, and a statement that is to hold
the fixtures cannot be the code they are written to satisfy. The day the
order paths ask the question, every opening placed in the suite asks it of
these fixtures as well.
"""
import asyncio
import dataclasses
import datetime as dt
import math
import time
from types import SimpleNamespace
from typing import Any, NamedTuple, Optional
from unittest.mock import AsyncMock, MagicMock

import pytest
from ib_async import Stock, Ticker
from ib_async.ticker import HaltedStatus, MarketDataType

from quote_support import LIVE, live_at_each_read, live_now, read_live

BOUND_S = 60.0                                   # the default of the bound the owner made configurable
CLOCK_SLACK_S = 2.0

PRICES = dict(bid=9.98, ask=10.02, last=10.01, close=9.90)
CONTRACT = Stock('AUDIT', 'SMART', 'USD', conId=100)


def why_not_usable(quote: Any, now: float, bound_s: float = BOUND_S, lost_at: Optional[float] = None) -> Optional[str]:
    """None when ``quote`` may size or value an opening at ``now`` (epoch
    seconds); else the first of the six clauses it fails."""
    received = getattr(quote, 'time', None)
    if not isinstance(received, dt.datetime) or received.utcoffset() is None:
        return 'it states no receive time'
    age = now - received.timestamp()
    if age < -CLOCK_SLACK_S:
        return 'it was received ahead of the clock'
    if age > bound_s:
        return 'it is older than the bound'
    if lost_at is not None and received.timestamp() <= lost_at:
        return 'it is not newer than the data loss on record'
    kind = getattr(quote, 'marketDataType', None)
    if isinstance(kind, bool) or not isinstance(kind, int) or kind != 1:
        return 'IBKR did not report it as live data'
    halt = getattr(quote, 'halted', None)
    if halt is None:
        return None
    if isinstance(halt, bool) or not isinstance(halt, (int, float)):
        return 'its halt status cannot be read'
    return 'a halt is reported' if not math.isnan(halt) and halt > 0 else None


def received_at(quote: Any) -> float:
    return quote.time.timestamp()


# --------------------------------------------------------------------------- the stand-ins the suite uses
def a_namespace() -> Any:
    return SimpleNamespace(contract=CONTRACT, **PRICES)


def a_mock() -> Any:
    return MagicMock(**PRICES)


def a_ticker_as_mmr_builds_it() -> Any:
    from trader.common.ib_compat import new_ticker             # unset fields are NaN, as on a live connection
    return new_ticker(CONTRACT, **PRICES)


def a_ticker_as_ib_async_builds_it() -> Any:
    ticker = Ticker(contract=CONTRACT)                         # unset fields are None
    for name, value in PRICES.items():
        setattr(ticker, name, value)
    return ticker


STAND_INS = [a_namespace, a_mock, a_ticker_as_mmr_builds_it, a_ticker_as_ib_async_builds_it]
by_name = pytest.mark.parametrize('build', STAND_INS, ids=lambda build: build.__name__)


# --------------------------------------------------------------------------- the rule is not satisfied by default
@by_name
def test_a_quote_that_nothing_stamped_is_a_quote_of_unknown_age(build):
    """Why the helper exists: a quote-shaped object with prices and nothing
    else fails the FIRST clause. (A Mock answers every question, with another
    Mock: that is not a time either.)"""
    assert why_not_usable(build(), time.time()) == 'it states no receive time'


def test_the_restated_rule_refuses_what_the_decision_names():
    """The statement the fixtures are held to is the decision's, clause by
    clause - so that "the fixtures pass it" says something."""
    now = float(int(time.time()))                              # whole seconds: a datetime keeps microseconds

    def quote(**changes):
        stated = dict(time=dt.datetime.fromtimestamp(now - 1.0, dt.timezone.utc), marketDataType=MarketDataType.LIVE)
        stated.update(changes)
        return SimpleNamespace(**PRICES, **stated)

    assert why_not_usable(quote(), now) is None
    assert why_not_usable(quote(halted=math.nan), now) is None                       # nothing reported yet
    assert why_not_usable(quote(halted=HaltedStatus.NOT_HALTED), now) is None
    assert why_not_usable(quote(halted=float(HaltedStatus.UNAVAILABLE)), now) is None
    # 1. unknown age
    assert why_not_usable(quote(time=None), now) == 'it states no receive time'
    assert why_not_usable(quote(time=dt.datetime.now()), now) == 'it states no receive time'          # naive
    assert why_not_usable(quote(time=now - 1.0), now) == 'it states no receive time'                  # not an instant
    # 2. an age that cannot be believed
    ahead = dt.datetime.fromtimestamp(now + 2.5, dt.timezone.utc)
    assert why_not_usable(quote(time=ahead), now) == 'it was received ahead of the clock'
    # 3. the bound, inclusive
    at_the_bound = dt.datetime.fromtimestamp(now - 60.0, dt.timezone.utc)
    past_it = dt.datetime.fromtimestamp(now - 60.5, dt.timezone.utc)
    assert why_not_usable(quote(time=at_the_bound), now) is None
    assert why_not_usable(quote(time=past_it), now) == 'it is older than the bound'
    assert why_not_usable(quote(time=past_it), now, bound_s=3_600.0) is None
    # 4. a loss on record
    assert why_not_usable(quote(), now, lost_at=now - 0.5) == 'it is not newer than the data loss on record'
    assert why_not_usable(quote(), now, lost_at=now - 30.0) is None
    # 5. the type
    for kind in (MarketDataType.FROZEN, MarketDataType.DELAYED, MarketDataType.DELAYED_FROZEN, None, 'LIVE', True):
        assert why_not_usable(quote(marketDataType=kind), now) == 'IBKR did not report it as live data', kind
    assert why_not_usable(quote(marketDataType=1), now) is None
    # 6. a halt
    for halt in (HaltedStatus.GENERAL, HaltedStatus.VOLATILITY, 1.0, 2.0):
        assert why_not_usable(quote(halted=halt), now) == 'a halt is reported', halt
    assert why_not_usable(quote(halted=MagicMock()), now) == 'its halt status cannot be read'
    # ... and the first clause that fails is the one named
    assert why_not_usable(quote(time=past_it, marketDataType=MarketDataType.DELAYED, halted=1.0), now) == (
        'it is older than the bound')


# --------------------------------------------------------------------------- live_now
@by_name
def test_live_now_states_a_receive_time_and_the_live_type_and_hands_back_the_same_quote(build):
    quote = build()
    before = time.time()
    assert live_now(quote) is quote
    after = time.time()
    assert quote.time.utcoffset() == dt.timedelta(0), 'an aware UTC instant, as ib_async stamps a Ticker'
    assert before - 0.001 <= received_at(quote) <= after + 0.001      # a datetime keeps microseconds
    assert quote.marketDataType == MarketDataType.LIVE == LIVE == 1
    assert isinstance(quote.marketDataType, int) and not isinstance(quote.marketDataType, bool)
    assert why_not_usable(quote, time.time()) is None
    assert {name: getattr(quote, name) for name in PRICES} == PRICES, 'the prices are the test\'s own'


def test_live_now_stamps_a_real_ticker_in_both_of_its_time_fields():
    """ib_async writes the packet's arrival into ``time`` (a datetime) and
    ``timestamp`` (the same instant as a float). One without the other is a
    Ticker no connection produces."""
    for build in (a_ticker_as_mmr_builds_it, a_ticker_as_ib_async_builds_it):
        ticker = live_now(build())
        assert ticker.timestamp == ticker.time.timestamp()
    assert not hasattr(live_now(a_namespace()), 'timestamp'), 'a stand-in is given the two facts and no more'


@by_name
@pytest.mark.parametrize('halt', [HaltedStatus.GENERAL, HaltedStatus.VOLATILITY, 1.0])
def test_live_now_leaves_a_halt_the_quote_states(build, halt):
    """A test that means a halted quote says so in its own line - and a stamp
    does not unsay it."""
    quote = build()
    quote.halted = halt
    assert live_now(quote).halted == halt
    assert why_not_usable(quote, time.time()) == 'a halt is reported'


def test_a_mock_quote_that_states_no_halt_is_given_none():
    """Every attribute of a Mock that nobody set is another Mock, and
    ``float(Mock())`` is 1.0: read as a number, a Mock quote is halted - and
    so is its delayed twin. ``live_now`` says "nothing reported" where the
    test said nothing; what the test did say stays."""
    assert float(MagicMock().halted) == 1.0, 'the reason: an unset Mock attribute reads as a general halt'
    quote = live_now(MagicMock(**PRICES))
    assert math.isnan(quote.halted) and math.isnan(quote.delayedHalted)
    assert why_not_usable(quote, time.time()) is None
    spoken = live_now(MagicMock(**PRICES, halted=0.0, delayedHalted=2.0))
    assert (spoken.halted, spoken.delayedHalted) == (0.0, 2.0)
    shaped = live_now(MagicMock(spec=Ticker))                  # a Mock in a Ticker's shape is a Mock
    assert math.isnan(shaped.halted) and why_not_usable(shaped, time.time()) is None


def test_live_now_stamps_again_and_overwrites_what_was_there():
    """It is a statement about NOW. A quote that was stamped a minute ago, or
    that a test marked delayed, and is then sent through ``live_now`` says
    "just now, live" - which is why a test that means otherwise does not send
    its quote through it."""
    quote = a_namespace()
    quote.time = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=6)
    quote.marketDataType = MarketDataType.DELAYED
    assert why_not_usable(quote, time.time()) == 'it is older than the bound'
    assert why_not_usable(live_now(quote), time.time()) is None


@pytest.mark.parametrize('moved_by', [86_400.0, -300.0], ids=['a day on', 'pinned five minutes back'])
def test_a_test_that_moves_the_clock_moves_the_stamp_with_it(monkeypatch, moved_by):
    """The suite has tests that pin ``time.time`` and tests that read every
    clock a day later (an outage that lasts). A rule that asks ``time.time()``
    how old a quote is reads the moved clock - so "just now" has to be now as
    the test has it. ``datetime.now()`` would not do: it reads the machine's
    clock whatever a test has done to ``time``, and the quote would be a day
    old, or received in the future."""
    machine = time.time
    moved = machine() + moved_by
    monkeypatch.setattr(time, 'time', lambda: moved)
    quote = live_now(a_namespace())
    assert received_at(quote) == pytest.approx(moved, abs=1e-3)
    assert why_not_usable(quote, time.time()) is None
    assert why_not_usable(quote, machine()) is not None, 'the stamp is the moved clock\'s, not the machine\'s'


# --------------------------------------------------------------------------- the bound
@by_name
def test_a_stamped_quote_passes_at_the_default_bound_and_fails_61_seconds_later(build):
    """What the stamp buys and for how long: the rule passes the quote for the
    bound's 60 s and not a second more. (The clock is the rule's argument, so
    nothing here waits.)"""
    quote = live_now(build())
    stamped = received_at(quote)
    assert why_not_usable(quote, stamped) is None
    assert why_not_usable(quote, stamped + 59.0) is None
    assert why_not_usable(quote, stamped + 61.0) == 'it is older than the bound'
    assert why_not_usable(quote, stamped + 61.0, bound_s=120.0) is None, 'the bound is a setting'


# --------------------------------------------------------------------------- read_live
def _minute_passes(quote: Any) -> None:
    """The quote as it stands 61 s after its last stamp."""
    quote.time -= dt.timedelta(seconds=61)
    if isinstance(quote, Ticker):
        quote.timestamp -= 61.0


@by_name
def test_read_live_stamps_the_quote_at_each_read(build):
    """A quote built once - a fixture attribute, a module-level constant -
    does not age over the suite: every read finds it received just now."""
    quote = build()
    get_snapshot = read_live(quote)
    assert why_not_usable(quote, time.time()) == 'it states no receive time', 'nothing is stamped before a read'

    first = asyncio.run(get_snapshot(CONTRACT))
    assert first is quote and why_not_usable(quote, time.time()) is None
    first_stamp = received_at(quote)

    _minute_passes(quote)
    assert why_not_usable(quote, time.time()) == 'it is older than the bound'
    second = asyncio.run(get_snapshot(CONTRACT, delayed=False))
    assert second is quote and why_not_usable(quote, time.time()) is None
    assert received_at(quote) >= first_stamp


def test_read_live_takes_whatever_arguments_a_snapshot_is_asked_with():
    quote = a_namespace()
    get_snapshot = read_live(quote)
    for args, kwargs in [((), {}), ((CONTRACT,), {}), ((CONTRACT, False), {}), ((), dict(contract=CONTRACT, delayed=True))]:
        assert asyncio.run(get_snapshot(*args, **kwargs)) is quote


def test_read_live_as_the_side_effect_of_an_async_mock_keeps_the_mocks_accounting():
    quote = a_namespace()
    snapshot = AsyncMock(side_effect=read_live(quote))
    assert asyncio.run(snapshot(CONTRACT)) is quote
    assert why_not_usable(quote, time.time()) is None
    snapshot.assert_awaited_once_with(CONTRACT)
    assert snapshot.await_count == 1


# --------------------------------------------------------------------------- live_at_each_read
def test_live_at_each_read_answers_the_quote_in_return_value_stamped_at_that_read():
    """The fixtures whose tests hand over their own quote with
    ``get_snapshot.return_value = quote``: the protocol is kept, and the quote
    handed over is stamped like the fixture's own."""
    fixture_quote, test_quote = a_namespace(), a_ticker_as_mmr_builds_it()
    snapshot = live_at_each_read(AsyncMock(return_value=fixture_quote))
    assert snapshot.return_value is fixture_quote
    assert why_not_usable(fixture_quote, time.time()) == 'it states no receive time', 'nothing is stamped before a read'

    assert asyncio.run(snapshot(CONTRACT)) is fixture_quote
    assert why_not_usable(fixture_quote, time.time()) is None

    snapshot.return_value = test_quote                         # what a test does
    assert asyncio.run(snapshot(CONTRACT)) is test_quote
    assert why_not_usable(test_quote, time.time()) is None

    _minute_passes(test_quote)
    assert why_not_usable(test_quote, time.time()) == 'it is older than the bound'
    assert asyncio.run(snapshot(CONTRACT)) is test_quote
    assert why_not_usable(test_quote, time.time()) is None

    assert snapshot.await_count == 3
    snapshot.assert_awaited_with(CONTRACT)


def test_live_at_each_read_answers_no_quote_object_as_it_is():
    snapshot = live_at_each_read(AsyncMock(return_value=a_namespace()))
    snapshot.return_value = None
    assert asyncio.run(snapshot(CONTRACT)) is None


def test_a_test_that_sets_its_own_side_effect_has_taken_the_read_over():
    """... which is how a test says "no market data", and how it hands an
    order path a quote that is NOT stamped: its own reader, in its own lines."""
    old = a_namespace()
    old.time, old.marketDataType = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=6), MarketDataType.LIVE
    snapshot = live_at_each_read(AsyncMock(return_value=a_namespace()))

    snapshot.side_effect = RuntimeError('10197: no market data')
    with pytest.raises(RuntimeError):
        asyncio.run(snapshot(CONTRACT))

    snapshot.side_effect = None
    snapshot.return_value = old
    assert asyncio.run(snapshot(CONTRACT)) is old
    assert why_not_usable(old, time.time()) == 'it is older than the bound', 'the test\'s quote, as the test made it'


# --------------------------------------------------------------------------- a quote nothing can be written on
class SlottedQuote:
    """Prices, and no room for anything else."""
    __slots__ = ('contract', 'bid', 'ask', 'last', 'close')

    def __init__(self, contract: Any, bid: float, ask: float, last: float, close: float) -> None:
        self.contract, self.bid, self.ask, self.last, self.close = contract, bid, ask, last, close


class TupleQuote(NamedTuple):
    contract: Any
    bid: float
    ask: float
    last: float
    close: float


@dataclasses.dataclass(frozen=True)
class FrozenQuote:
    contract: Any
    bid: float
    ask: float
    last: float
    close: float


class HalfSlottedQuote(SlottedQuote):
    """Room for a receive time and for nothing after it."""
    __slots__ = ('time',)


UNWRITABLE = [SlottedQuote, TupleQuote, FrozenQuote, HalfSlottedQuote]
unwritable = pytest.mark.parametrize('kind', UNWRITABLE, ids=lambda kind: kind.__name__)


@unwritable
def test_a_quote_that_takes_no_stamp_is_handed_back_as_it_is_by_every_reader(kind):
    """A stamp never changes what a read answers. The three ways to stamp
    stand where ``client.get_snapshot`` is, and an exception that leaves that
    place is, to an order path, "there is no market data": an exit given as an
    amount would be refused over a quote that holds a price. So a quote that
    cannot be written on is answered - the same object, its prices as they
    were - and is what it was before: a quote of unknown age."""
    quote = kind(CONTRACT, **PRICES)
    assert live_now(quote) is quote
    assert asyncio.run(read_live(quote)(CONTRACT)) is quote
    snapshot = live_at_each_read(AsyncMock(return_value=quote))
    assert asyncio.run(snapshot(CONTRACT)) is quote and snapshot.await_count == 1
    assert {name: getattr(quote, name) for name in PRICES} == PRICES
    assert why_not_usable(quote, time.time()) is not None, 'nothing was stated, so nothing is claimed'
    assert getattr(quote, 'marketDataType', None) is None


def test_no_quote_object_is_answered_as_it_is_by_every_reader():
    """``None`` - a harness's "the request answered nothing" - is not an
    error of the stamp either, whichever of the three a fixture uses."""
    assert live_now(None) is None
    assert asyncio.run(read_live(None)(CONTRACT)) is None


# --------------------------------------------------------------------------- across the RPC
@pytest.mark.parametrize('build', [a_ticker_as_mmr_builds_it, a_ticker_as_ib_async_builds_it],
                         ids=lambda build: build.__name__)
def test_what_live_now_states_survives_the_rpc_codec(build):
    """``MMR.approve`` sizes a proposal's amount on a Ticker that has crossed
    the wire. The two facts cross with it (and through the restricted
    unpickler: an aware UTC datetime and ib_async's own enum)."""
    from trader.messaging.clientserver import pack, unpack
    sent = live_now(build())
    arrived = unpack(pack({'result': sent}))['result']
    assert arrived is not sent and isinstance(arrived, Ticker)
    assert arrived.time == sent.time and arrived.time.utcoffset() == dt.timedelta(0)
    assert arrived.marketDataType == MarketDataType.LIVE
    assert why_not_usable(arrived, time.time()) is None
    assert {name: getattr(arrived, name) for name in PRICES} == PRICES
