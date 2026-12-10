"""A quote belongs to the instrument it is reported for.

The rebalancer prices a sleeve, `orders` values a book and a scan ranks a
market from ONE batch of quotes: N requests in flight on one connection, their
ticks, refusals and silences interleaved however IBKR sends them, and one row
back per instrument. A row is then matched to a name and turned into shares.
Nothing downstream can check a row: it carries a conId and eight numbers. If
the numbers are another instrument's - a neighbour's ticks taken for this
request, the first contract's id stamped on every row, a refused name paired
with whatever arrived - the plan is sized on the wrong price and looks fine.

The invariant, for EVERY batch and EVERY interleaving of its members' ticks,
errors and silences:

* every row names an instrument that was asked for, at most once, and carries
  exactly the prices IBKR delivered FOR THAT INSTRUMENT'S request;
* a field IBKR did not deliver is unset in the row. It is not filled in from
  the instrument's own other fields either: a name with a book and no trade
  has no last - not its previous close, which a consumer would then take for
  a trade - and a name with no previous close has none, not its last;
* an instrument that was refused, or never answered, has no row - it is never
  given a neighbour's prices or made-up ones;
* through the SDK, every name the caller asked for gets its own instrument's
  quote or None.

The whole path is real: ``MMR.snapshots_by_symbol`` -> the RPC method ->
``Trader.get_snapshots_batch`` -> ``IBAIORx.get_snapshots_batch`` -> ib_async,
with ticks and errors delivered as protobuf frames for each request's own id
(tests/snapshot_path_harness.py). Only the socket and the ZMQ hop are absent.
Two of the instruments share a ticker on different exchanges, so identity by
symbol is not identity.

Scope: instruments with a conId (every SDK and scanner path resolves one
before it asks). Two contracts WITHOUT a conId in one batch share their ticks
today - a tick is matched to a request by conId, and 0 equals 0. That is
latent (the RPC accepts any contract; no caller sends one) and is deliberately
outside this property rather than asserted either way.
"""
import asyncio
import math
from unittest.mock import MagicMock

from hypothesis import HealthCheck, example, given, settings, strategies as st

from snapshot_path_harness import Wire, at, run_virtual, stock
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading.trading_runtime import Trader

# name the caller uses -> the instrument it means. BHP is listed twice.
BOOK = {
    'AAPL': stock(265598, 'AAPL'),
    'MSFT': stock(272093, 'MSFT'),
    'BHP': stock(4036812, 'BHP', currency='AUD', exchange='ASX', primary='ASX'),
    'BHP.US': stock(40546227, 'BHP', currency='USD', exchange='SMART', primary='NYSE'),
    'BRK.B': stock(72063691, 'BRK B', primary='NYSE'),
    '7203': stock(28399393, '7203', currency='JPY', exchange='TSEJ', primary='TSEJ'),
    'SHEL': stock(563373811, 'SHEL', currency='GBP', exchange='LSE', primary='LSE'),
}
NAMES = sorted(BOOK)
BY_CONID = {contract.conId: contract for contract in BOOK.values()}
FIELDS = ('bid', 'ask', 'last', 'open', 'high', 'low', 'close', 'volume')


def truth(contract) -> dict:
    """The quote IBKR holds for ``contract``: distinct for every instrument
    and every field, so a row built from the wrong Ticker or the wrong field
    cannot equal it by accident."""
    base = 10.0 + (contract.conId % 9_973) / 7.0
    return dict(bid=round(base - 0.11, 4), ask=round(base + 0.13, 4), last=round(base + 0.02, 4),
                open=round(base - 0.5, 4), high=round(base + 1.7, 4), low=round(base - 1.3, 4),
                close=round(base - 0.9, 4), volume=float(1_000 + contract.conId % 8_191))


# An answer IN PART: IBKR delivers these fields for the request and no others. Each is a state a market is
# really in. Between them `last` and `close` - the two a wrong row would most plausibly lend each other - are
# each seen delivered WITHOUT the other, beside a book.
IN_PART = {
    'partial': ('last', 'close'),                            # after hours: a trade from an earlier session, no book
    'no last trade': ('bid', 'ask', 'close', 'volume'),      # a book, and nothing has traded
    'no previous close': ('bid', 'ask', 'last'),             # quoted and traded, with no earlier session
}
OUTCOMES = ('complete', 'in two packets', 'partial', 'refused', 'silent', 'streamed',
            'no last trade', 'no previous close')


class Streamed(tuple):
    """An outcome: the instrument has a live stream - a strategy's feed - that
    holds exactly these fields when the batch is asked for, and does not tick
    again. (``'streamed'`` is the same with every field.)"""


_TIMES = st.integers(min_value=1, max_value=14).map(lambda k: round(0.07 + 0.23 * k, 2))      # all inside 3.3 s
MEMBERS = st.lists(st.tuples(st.sampled_from(NAMES), st.sampled_from(OUTCOMES), _TIMES, _TIMES),
                   min_size=1, max_size=6, unique_by=lambda member: member[0])


def _expected_fields(outcome, contract) -> dict | None:
    """What a row for ``contract`` must hold, or None when it must not exist."""
    quote = truth(contract)
    if outcome in ('complete', 'in two packets', 'streamed'):
        return quote
    delivered = _delivered(outcome)
    if delivered is not None:                   # in part: IBKR's value where it delivered one, nothing elsewhere
        return {name: (quote[name] if name in delivered else math.nan) for name in FIELDS}
    return None


def _delivered(outcome) -> tuple | None:
    """The fields IBKR delivers for a request with this outcome, or None when
    it delivers none. An outcome is one of the names above or - an answer in
    part, spelled out - the tuple of the fields delivered."""
    if outcome in ('complete', 'in two packets', 'streamed'):
        return FIELDS
    if isinstance(outcome, tuple):
        return outcome
    return IN_PART.get(outcome)


async def _ask(wire: Wire, members, delayed: bool):
    """Ask the RPC surface for the batch and deliver every member's outcome,
    interleaved by the members' own times."""
    trader = object.__new__(Trader)
    trader.client = wire.rx
    api = TraderServiceApi(trader)
    for name, outcome, _, _ in members:
        if outcome == 'streamed':               # a strategy already streams it: fully quoted, before the batch
            wire.quote(wire.open_stream(BOOK[name]), **truth(BOOK[name]))
        elif isinstance(outcome, Streamed):     # ... or streams it with only part of a quote
            wire.quote(wire.open_stream(BOOK[name]), **{k: truth(BOOK[name])[k] for k in outcome})
    mark = wire.mark()
    pending = asyncio.ensure_future(api.get_snapshots_batch([BOOK[name] for name, *_ in members], delayed))
    await asyncio.sleep(0.01)                   # every member's request goes out
    for name, outcome, first, second in members:
        contract, quote = BOOK[name], truth(BOOK[name])
        if outcome in ('streamed', 'silent') or isinstance(outcome, Streamed):
            continue
        req_id = wire.request_id(contract.conId, mark)
        if outcome == 'complete':
            at(first, lambda r=req_id, q=quote: wire.quote(r, **q))
        elif outcome == 'in two packets':       # the quote server and the price server answer separately
            book = {k: quote[k] for k in ('bid', 'ask')}
            rest = {k: quote[k] for k in FIELDS if k not in book}
            at(min(first, second), lambda r=req_id, q=book: wire.quote(r, **q))
            at(max(first, second) + 0.01, lambda r=req_id, q=rest: wire.quote(r, **q))
        elif outcome == 'refused':
            at(first, lambda r=req_id: wire.error(r, 354, 'Requested market data is not subscribed.'))
        else:                                   # answered in part: these fields, in one packet, and no others
            part = {k: quote[k] for k in _delivered(outcome)}
            at(first, lambda r=req_id, q=part: wire.quote(r, **q))
    return await pending


def _same(value, expected) -> bool:
    if isinstance(expected, float) and math.isnan(expected):
        return isinstance(value, float) and math.isnan(value)
    return value == expected


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(members=MEMBERS, delayed=st.booleans())
@example(members=[('BHP', 'complete', 0.3, 0.3), ('BHP.US', 'refused', 0.3, 0.3)], delayed=False)
@example(members=[('AAPL', 'refused', 0.3, 0.3), ('MSFT', 'complete', 0.53, 0.3), ('7203', 'silent', 0.3, 0.3)],
         delayed=True)
@example(members=[('MSFT', 'in two packets', 0.3, 2.37), ('BRK.B', 'in two packets', 0.53, 0.76),
                  ('AAPL', 'partial', 0.53, 0.3)], delayed=False)
# Both listings of one ticker answered: two rows, one for each conId. Identity by symbol keeps one of them.
@example(members=[('BHP', 'complete', 0.3, 0.3), ('BHP.US', 'complete', 0.53, 0.3)], delayed=False)
# A book and no trade: the row has no last. A name with no earlier session: the row has no previous close.
@example(members=[('7203', 'no last trade', 0.3, 0.3), ('SHEL', 'complete', 0.53, 0.3)], delayed=False)
@example(members=[('AAPL', 'no previous close', 0.53, 0.3), ('MSFT', 'partial', 0.3, 0.3)], delayed=True)
def test_every_row_carries_the_prices_of_the_instrument_it_names(members, delayed):
    async def main():
        wire = Wire()
        rows = await _ask(wire, members, delayed)
        return wire, rows

    wire, rows = run_virtual(main)
    asked = {BOOK[name].conId: outcome for name, outcome, _, _ in members}
    seen = [row['conId'] for row in rows]
    assert len(seen) == len(set(seen)), f'an instrument has two rows: {seen}'
    assert set(seen) <= set(asked), f'a row for an instrument nobody asked for: {set(seen) - set(asked)}'

    for row in rows:
        contract = BY_CONID[row['conId']]
        expected = _expected_fields(asked[row['conId']], contract)
        assert expected is not None, (
            f'{contract.symbol} ({row["conId"]}) was {asked[row["conId"]]} and still has a row: {row}')
        for name in FIELDS:
            assert _same(row[name], expected[name]), (
                f'{contract.symbol} ({row["conId"]}) {name}: the row says {row[name]}, IBKR sent {expected[name]} '
                f'for this instrument')
        assert (row['symbol'], row['currency']) == (contract.symbol, contract.currency)
        # ... and the venue it names is its own instrument's - the one thing that tells two listings of a ticker
        # apart to whoever reads the row - not a neighbour's
        assert row['exchange'] in (contract.primaryExchange, contract.exchange), (
            f'{contract.symbol} ({row["conId"]}) trades on {contract.primaryExchange} / {contract.exchange}; '
            f'the row says {row["exchange"]}')

    answered = {con_id for con_id, outcome in asked.items() if outcome not in ('refused', 'silent')}
    assert answered <= set(seen), f'an instrument that answered has no row: {answered - set(seen)}'

    # every request was a one-time snapshot, and the batch left the feeds as it found them
    streamed = {BOOK[name].conId for name, outcome, _, _ in members if outcome == 'streamed'}
    batch_requests = [m for m in wire.requests() if m[2] not in streamed]
    assert all(snapshot for _, _, _, snapshot, _ in batch_requests)
    assert wire.regulatory() == [], 'a member was asked for as a REGULATORY snapshot, which IBKR bills per request'
    assert {hash(BY_CONID[con_id]) for con_id in streamed} == set(wire.rx._streaming_contracts)
    assert wire.cancels() == []


# Every way of being answered in part, not only the named ones: any of the eight fields, in the order of FIELDS.
_ANY_FIELDS = st.sets(st.sampled_from(FIELDS), min_size=1).map(lambda some: tuple(f for f in FIELDS if f in some))
IN_PART_MEMBERS = st.lists(st.tuples(st.sampled_from(NAMES), _ANY_FIELDS, _TIMES, _TIMES),
                           min_size=1, max_size=4, unique_by=lambda member: member[0])


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(members=IN_PART_MEMBERS, delayed=st.booleans())
# One side of a book each; the day's range and no price beside a namesake with a trade; a volume and nothing else.
@example(members=[('MSFT', ('ask',), 0.3, 0.3), ('AAPL', ('bid',), 0.53, 0.3)], delayed=False)
@example(members=[('BHP', ('open', 'high', 'low'), 0.3, 0.3), ('BHP.US', ('last',), 0.53, 0.3)], delayed=False)
@example(members=[('SHEL', ('volume',), 0.3, 0.3)], delayed=True)
def test_a_row_holds_what_ibkr_delivered_and_nothing_in_place_of_what_it_did_not(members, delayed):
    """The outcomes of the property above are states a market is really in.
    This is every other way of being answered in part: for EVERY subset of
    the eight fields, a row holds IBKR's value for each field that was
    delivered and nothing for each that was not - whatever the row itself,
    or a neighbour's, holds that could have been put there instead."""
    async def main():
        return await _ask(Wire(), members, delayed)

    rows = run_virtual(main)
    by_conid = {row['conId']: row for row in rows}
    assert len(by_conid) == len(rows) == len(members), (
        f'every member was answered, if only in part: {len(rows)} rows for {len(members)} members')
    for name, delivered, _, _ in members:
        contract = BOOK[name]
        row, quote = by_conid[contract.conId], truth(contract)
        for field in FIELDS:
            assert _same(row[field], quote[field] if field in delivered else math.nan), (
                f'{name} ({contract.conId}) {field}: the row says {row[field]}; IBKR '
                + (f'sent {quote[field]}' if field in delivered else f'sent nothing for it, only {delivered}'))


# ... and the same when what holds part of a quote is the instrument's own live stream, quiet since.
STREAMS_IN_PART = st.lists(st.tuples(st.sampled_from(NAMES), st.one_of(_ANY_FIELDS, _ANY_FIELDS.map(Streamed)),
                                     _TIMES, _TIMES),
                           min_size=1, max_size=4, unique_by=lambda member: member[0])
A_PRICE = {'bid', 'ask', 'last', 'close'}       # what a quiet stream has to hold to be an answer at all


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(members=STREAMS_IN_PART, delayed=st.booleans())
# A strategy's stream after hours - a last and a previous close, no book - beside a request answered with a book
# and no trade; a stream with a book and no trade yet beside its namesake; a stream that holds no price at all.
@example(members=[('AAPL', Streamed(('last', 'close')), 0.3, 0.3), ('MSFT', ('bid', 'ask', 'close'), 0.53, 0.3)],
         delayed=False)
@example(members=[('BHP', Streamed(('bid', 'ask', 'close', 'volume')), 0.3, 0.3), ('BHP.US', ('last', 'close'), 0.3, 0.3)],
         delayed=False)
@example(members=[('7203', Streamed(('open', 'volume')), 0.3, 0.3), ('SHEL', Streamed(('close',)), 0.3, 0.3)],
         delayed=True)
def test_a_row_for_an_instrument_whose_stream_holds_part_of_a_quote_holds_that_part_and_no_more(members, delayed):
    """A published instrument after hours, or before its open: its stream
    holds a last and no book, or a book and no trade, and does not tick again
    while the batch waits. The quote request sends nothing for it - ib_async
    answers with the stream - so the row is made from what the stream holds:
    exactly that, for every subset of the eight fields, beside members that
    are answered in part on requests of their own.

    The one member that may have no row is a stream that holds no bid, ask,
    last or previous close: it has nothing to quote."""
    async def main():
        return await _ask(Wire(), members, delayed)

    rows = run_virtual(main)
    by_conid = {row['conId']: row for row in rows}
    assert len(by_conid) == len(rows), f'an instrument has two rows: {[row["conId"] for row in rows]}'
    for name, held, _, _ in members:
        contract = BOOK[name]
        row, quote = by_conid.get(contract.conId), truth(contract)
        if row is None:
            assert isinstance(held, Streamed) and not A_PRICE & set(held), (
                f'{name} ({contract.conId}) has no row, and '
                + (f'its stream holds {tuple(held)}' if isinstance(held, Streamed) else f'was answered with {held}'))
            continue
        for field in FIELDS:
            assert _same(row[field], quote[field] if field in held else math.nan), (
                f'{name} ({contract.conId}) {field}: the row says {row[field]}; '
                + (f'IBKR sent {quote[field]}' if field in held else f'nothing was delivered for it, only {tuple(held)}'))


@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(members=MEMBERS, unresolvable=st.sets(st.sampled_from(NAMES), max_size=2), delayed=st.booleans())
@example(members=[('BRK.B', 'complete', 0.3, 0.3), ('BHP', 'refused', 0.53, 0.3), ('BHP.US', 'complete', 0.3, 0.3)],
         unresolvable=set(), delayed=False)
@example(members=[('BHP', 'complete', 0.3, 0.3), ('BHP.US', 'complete', 0.53, 0.3)], unresolvable=set(), delayed=False)
@example(members=[('7203', 'no last trade', 0.3, 0.3), ('AAPL', 'no previous close', 0.53, 0.3)],
         unresolvable=set(), delayed=True)
def test_through_the_sdk_every_name_gets_its_own_instruments_quote_or_none(members, unresolvable, delayed):
    """What the rebalancer's pricer and `orders` call. The SDK matches rows to
    the names it was asked for; the transport between them is replaced by a
    direct call to the server method, run to completion on a connection of its
    own."""
    plan = {name: (outcome, first, second) for name, outcome, first, second in members}
    asked_for = []

    def over_the_wire(contracts, delayed_flag):
        by_conid = {BOOK[name].conId: name for name in plan}
        wanted = [(by_conid[c.conId], *plan[by_conid[c.conId]]) for c in contracts]
        asked_for.append(([c.conId for c in contracts], delayed_flag))

        async def main():
            return await _ask(Wire(), wanted, delayed_flag)

        return run_virtual(main)

    def resolve(symbol, exchange='', currency=''):
        if symbol in unresolvable:
            raise ValueError(f'{symbol} resolves to several listings')
        return BOOK[symbol]

    client = MagicMock()
    client.is_setup = True
    client.rpc.return_value.get_snapshots_batch.side_effect = over_the_wire
    client.rpc.return_value.get_trades.return_value = {}          # no working orders of our own
    sdk = MMR.__new__(MMR)
    sdk._client = client
    sdk._resolve_contract = resolve

    answers = sdk.snapshots_by_symbol(list(plan), delayed=delayed)

    assert set(answers) == set(plan), 'every name asked for has an answer, and no other'
    resolvable = [name for name in plan if name not in unresolvable]
    assert asked_for == ([([BOOK[name].conId for name in resolvable], delayed)] if resolvable else [])
    for name, (outcome, _, _) in plan.items():
        answer, contract = answers[name], BOOK[name]
        expected = None if name in unresolvable else _expected_fields(outcome, contract)
        if expected is None:
            assert answer is None, f'{name} was {"unresolvable" if name in unresolvable else outcome}: {answer}'
            continue
        assert answer is not None and answer['conId'] == contract.conId, f'{name}: {answer}'
        for field in FIELDS:
            assert _same(answer[field], expected[field]), (
                f'{name} ({contract.conId}) {field}: the SDK says {answer[field]}, IBKR sent {expected[field]}')
