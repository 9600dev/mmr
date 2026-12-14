"""The rebalancer's production adapter (trader/rebalance/sdk_gateway.py): what it believes of a snapshot.

Three things come out of the adapter and every one of them becomes money:

* the PRICE each order of a batch is sized at (``price_from_snapshot``): the last trade if there is
  one, else the midpoint of an uncrossed quote, else the previous close, else nothing. Until this file
  the suite could not tell that order from any other: the fixture's midpoint equalled its last and no
  snapshot carried a close beside a last, so "previous close first" and "midpoint before last" both
  passed every test (gap register G62, S14-D67);
* the BOOK the sleeve's holdings are clamped to (``stock_positions``): a read that fails must raise and
  a size that cannot be read must never arrive as a number (G39, S14-D60);
* the EVIDENCE the journal is filled from (``evidence_from_snapshot``): a broker number the adapter
  cannot read must never turn into a fact (G62, S14-D64).

The examples use three DIFFERENT numbers for last, midpoint and close on purpose, a second instrument,
bid != ask != last, and a second account.
"""
from __future__ import annotations

import datetime as dt
import io
import json
import math
import sys
from decimal import Decimal
from types import SimpleNamespace

import ib_async
import pandas as pd
import pytest
from hypothesis import example, given, settings, strategies as st

from rebalance_fakes import TODAY, FakeGateway, executed, make_doc, write_targets
from test_rebalance_gateway import ACCOUNT, FakeMMR, _row, order_row, receipt_row, snapshot_reply
from trader.rebalance.__main__ import main
from trader.rebalance.fills import check_journal_current, reconcile_sleeve
from trader.rebalance.plan import PositionLimits, Refusal, make_plan
from trader.rebalance.ports import Execution, ExecutionEvidence, OrderObservation, ProposalRecord
from trader.rebalance.sdk_gateway import SdkGateway, evidence_from_snapshot, price_from_snapshot
from trader.rebalance.targets import validate_targets
from trader.trading.proposal import TradeProposal

UTC = dt.timezone.utc
NAN = float('nan')
INF = float('inf')
UNSET = sys.float_info.max            # ib_async's UNSET_DOUBLE: finite, positive, and not a price
MISSING = object()                    # the key is absent from the snapshot


# ---------------------------------------------------------------------------
# The documented rule, restated independently of the code under test
# ---------------------------------------------------------------------------

def _usable(value) -> float | None:
    """A snapshot field is a price when it reads as a finite number above zero. Anything else is not.
    "Reads as a number" is float()'s reading: a number, or text that spells one - pinned by exact
    examples in "what a field that is not a float is read as", below."""
    if value is MISSING or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) and number > 0 else None


def documented_price(last, bid, ask, close) -> float | None:
    """sdk_gateway.price_from_snapshot's docstring: last, else bid/ask midpoint, else close - or None."""
    last, bid, ask, close = _usable(last), _usable(bid), _usable(ask), _usable(close)
    if last is not None:
        return last
    if bid is not None and ask is not None and ask >= bid:
        return (bid + ask) / 2.0
    return close


def _snap(last=MISSING, bid=MISSING, ask=MISSING, close=MISSING) -> dict:
    """A snapshot as MMR.snapshot returns it (the keys the adapter reads, plus ones it must ignore)."""
    snap = {'symbol': 'AAPL', 'conId': 265598, 'bidSize': 3.0, 'askSize': 5.0, 'lastSize': 1.0,
            'open': 77.0, 'high': 78.0, 'low': 76.0, 'volume': 1e6, 'exchange': 'NASDAQ', 'currency': 'USD'}
    for key, value in (('last', last), ('bid', bid), ('ask', ask), ('close', close)):
        if value is not MISSING:
            snap[key] = value
    return snap


# ---------------------------------------------------------------------------
# Precedence: three different numbers, so each wrong order gives a different answer
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('fields, expected', [
    # last trade, quote and close all usable and all different: the last trade is the price
    (dict(last=101.0, bid=99.0, ask=100.0, close=90.0), 101.0),
    (dict(last=7.25, bid=400.0, ask=402.0, close=1500.0), 7.25),
    # no last trade (NaN, IB's -1, zero, text, None, absent): the midpoint of the quote, not the close
    (dict(last=NAN, bid=99.0, ask=100.0, close=90.0), 99.5),
    (dict(last=-1.0, bid=99.0, ask=100.0, close=90.0), 99.5),
    (dict(last=0.0, bid=99.0, ask=100.0, close=90.0), 99.5),
    (dict(last='n/a', bid=99.0, ask=100.0, close=90.0), 99.5),
    (dict(last=None, bid=99.0, ask=100.0, close=90.0), 99.5),
    (dict(bid=99.0, ask=100.0, close=90.0), 99.5),
    (dict(last=INF, bid=99.0, ask=100.0, close=90.0), 99.5),
    (dict(bid=250.0, ask=250.0), 250.0),                              # a locked quote is uncrossed
    # no last trade and no usable quote: the previous close
    (dict(last=NAN, bid=100.0, ask=99.0, close=90.0), 90.0),            # crossed
    (dict(last=NAN, bid=99.0, ask=NAN, close=90.0), 90.0),              # one side only
    (dict(last=NAN, bid=NAN, ask=100.0, close=90.0), 90.0),
    (dict(last=NAN, bid=-1.0, ask=-1.0, close=90.0), 90.0),             # IB writes "no quote" as -1
    (dict(last=NAN, bid=0.0, ask=100.0, close=90.0), 90.0),
    (dict(close=120.0), 120.0),
    # nothing usable: no price, and never a guess from one side of a quote
    (dict(last=NAN, bid=99.0, ask=NAN, close=NAN), None),
    (dict(bid=99.0), None),
    (dict(ask=100.0), None),
    (dict(bid=100.0, ask=99.0), None),
    (dict(last=-5.0, bid=-1.0, ask=-1.0, close=0.0), None),
    (dict(last=-INF, close=-INF), None),
    (dict(last='', bid='x', ask=None, close='closed'), None),
    (dict(), None),
])
def test_the_price_is_last_then_the_midpoint_of_an_uncrossed_quote_then_the_close(fields, expected):
    assert price_from_snapshot(_snap(**fields)) == expected
    assert documented_price(**{k: fields.get(k, MISSING) for k in ('last', 'bid', 'ask', 'close')}) == expected


def test_no_snapshot_is_no_price():
    assert price_from_snapshot(None) is None
    assert price_from_snapshot({}) is None


def test_numbers_that_arrive_as_other_numeric_types_are_read_as_numbers():
    assert price_from_snapshot({'last': 200}) == 200.0                               # an int
    assert price_from_snapshot({'last': Decimal('200.5'), 'close': 1.0}) == 200.5    # ib_async 3 holds Decimals
    assert price_from_snapshot({'bid': Decimal('99'), 'ask': 100, 'close': 90.0}) == 99.5
    assert isinstance(price_from_snapshot({'last': Decimal('200.5')}), float)


# What a field that is not a float is read as. TODAY'S READING, pinned so that it cannot change
# unnoticed - not a statement that it is right. MMR.snapshot and snapshots_by_symbol hand the adapter
# floats and None; text or a bool is what a field would be after some other transport.
#   * text that spells a number is read as that number (the planner's own check, plan._priced, reads a
#     price the same way);
#   * True is read as a price of $1.00. The planner refuses a bool price
#     (tests/test_rebalance_mutation_kills.py::test_bool_and_text_prices_are_unpriceable) - and can no
#     longer do so once the adapter has turned it into the float 1.0. Recorded for the owner.
@pytest.mark.parametrize('value, read_as', [
    ('101.5', 101.5), (' 101.5 ', 101.5), ('1e2', 100.0), ('7', 7.0),
    (True, 1.0),
    ('-3', None), ('0', None), ('nan', None), ('inf', None), ('', None), ('1,000', None), ('101.5 USD', None),
    (False, None), ([101.5], None), ({'price': 101.5}, None),
])
def test_today_a_field_is_read_the_way_float_reads_it_numeric_text_and_true_included(value, read_as):
    for field in ('last', 'close'):
        assert price_from_snapshot(_snap(**{field: value})) == read_as
    # as one side of a quote, beside a real ask of 200 (bid) or a real bid of 0.5 (ask)
    assert price_from_snapshot(_snap(bid=value, ask=200.0)) == (None if read_as is None else (read_as + 200.0) / 2)
    assert price_from_snapshot(_snap(bid=0.5, ask=value)) == (None if read_as is None else (0.5 + read_as) / 2)
    assert _usable(value) == read_as                 # ... and the rule restated above reads it the same way


_positive = st.floats(min_value=0.01, max_value=1e6, allow_nan=False, allow_infinity=False)
_not_a_price = st.sampled_from([NAN, -1.0, 0.0, -0.0, INF, -INF, -250.0, None, 'n/a', '', MISSING])
# numbers that do not arrive as floats: text that spells one (or does not), a bool, a Decimal
_not_a_float = st.sampled_from(['101.5', ' 7 ', '250', '-3', '0', 'nan', 'inf', True, False, Decimal('99.25')])
_field = st.one_of(_positive, _positive, _not_a_price, st.integers(1, 5000), _not_a_float)
# bid and ask drawn from one short list as well, so equal and crossed quotes are common
_quote_side = st.one_of(_field, st.sampled_from([99.0, 100.0, 100.5]))


@settings(max_examples=400, deadline=None)
@example(last=101.0, bid=99.0, ask=100.0, close=90.0)       # all three usable, all different
@example(last=NAN, bid=99.0, ask=100.0, close=90.0)         # quote and close usable, different
@example(last=NAN, bid=100.0, ask=99.0, close=90.0)         # crossed quote
@example(last=MISSING, bid=99.0, ask=MISSING, close=MISSING)  # one side of a quote alone
@example(last=-1.0, bid=-1.0, ask=-1.0, close=-1.0)
@given(last=_field, bid=_quote_side, ask=_quote_side, close=_field)
def test_every_snapshot_is_priced_by_the_documented_rule_and_never_by_a_guess(last, bid, ask, close):
    """For ALL mixes of usable numbers, NaN, IB's -1, zero, infinities, text, None and absent keys."""
    price = price_from_snapshot(_snap(last, bid, ask, close))
    assert price == documented_price(last, bid, ask, close)
    if price is not None:
        assert isinstance(price, float) and math.isfinite(price) and price > 0
        # never invented: it is one of the snapshot's own numbers, or the midpoint of its quote
        own = {_usable(last), _usable(close)}
        if _usable(bid) is not None and _usable(ask) is not None:
            own.add((_usable(bid) + _usable(ask)) / 2.0)
        assert price in own


TEN_KINDS = [MISSING, None, NAN, -1.0, 0.0, 'n/a', 90.0, 99.0, 100.0, 101.0]


def test_every_combination_of_ten_kinds_of_field_value_is_priced_by_the_rule():
    """Exhaustive over a finite domain: 10 values for each of last, bid, ask, close - 10,000 snapshots."""
    import itertools
    wrong = [(fields, price_from_snapshot(_snap(*fields)), documented_price(*fields))
             for fields in itertools.product(TEN_KINDS, repeat=4)
             if price_from_snapshot(_snap(*fields)) != documented_price(*fields)]
    assert wrong == []
    answers = {documented_price(*fields) for fields in itertools.product(TEN_KINDS, repeat=4)}
    assert answers == {None, 90.0, 99.0, 100.0, 101.0, 94.5, 95.0, 95.5, 99.5, 100.5}    # every branch is reached


# ---------------------------------------------------------------------------
# The unset sentinel (register G62, skeptic's extra finding 5 for S14)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('fields, expected', [
    (dict(last=UNSET), None),
    (dict(last=UNSET, bid=99.0, ask=100.0, close=90.0), 99.5),      # the next source in line, not the sentinel
    (dict(last=NAN, bid=UNSET, ask=UNSET), None),                   # today: infinity
    (dict(last=NAN, bid=99.0, ask=UNSET, close=90.0), 90.0),        # today: 8.99e307, half a sentinel
    (dict(close=UNSET), None),
])
def test_the_unset_sentinel_is_never_a_price_nor_part_of_one(fields, expected):
    """The documented rule with one more thing that is not a price: the value ib_async writes for "unset"."""
    assert price_from_snapshot(_snap(**fields)) == expected


def test_a_held_name_priced_at_the_unset_sentinel_is_not_sold(tmp_duckdb_path):
    targets = validate_targets(make_doc(weights={'AAPL': 0.5, 'MSFT': 0.3}))
    gateway = _gateway(tmp_duckdb_path, snapshots={'AAPL': {'last': UNSET}, 'MSFT': {'last': 400.0}},
                       positions=[('AAPL', 'STK', 25.0), ('MSFT', 'STK', 7.0)])
    gateway.record_fills([_journal_row('seed-aapl', 'AAPL', 25.0), _journal_row('seed-msft', 'MSFT', 7.0)])
    try:
        plan = make_plan(targets, gateway, today=TODAY)
    except Refusal:
        return
    assert [(o.action, o.symbol) for o in plan.orders if o.symbol == 'AAPL'] == []


ELEVEN_KINDS = TEN_KINDS + [UNSET]


def test_every_combination_of_eleven_kinds_of_field_value_prices_the_sentinel_like_an_absent_field():
    """BUG-159 / decision 70. Exhaustive: the ten kinds and the unset sentinel for each of last, bid, ask
    and close - 14,641 snapshots. The rule, written without the code under test: a field that holds the
    sentinel is priced exactly as if the snapshot did not have that key."""
    import itertools

    def absent_if_unset(value):
        return MISSING if isinstance(value, float) and value == UNSET else value

    wrong = []
    for fields in itertools.product(ELEVEN_KINDS, repeat=4):
        price = price_from_snapshot(_snap(*fields))
        expected = documented_price(*(absent_if_unset(value) for value in fields))
        if price != expected:
            wrong.append((fields, price, expected))
    assert wrong == []
    assert len(list(itertools.product(ELEVEN_KINDS, repeat=4))) == 14_641


@pytest.mark.parametrize('bid, ask', [
    (1.5e308, 1.7e308),                                              # today: infinity (the sum overflows)
    (math.nextafter(UNSET, 0.0), math.nextafter(UNSET, 0.0)),        # the largest numbers that ARE prices, locked
    (9e307, math.nextafter(UNSET, 0.0)),
])
def test_a_quote_of_two_real_sides_too_large_to_add_still_has_a_midpoint_between_them(bid, ask):
    """The contract says "None, or a finite number that is not the sentinel" of EVERY snapshot. Two real
    sides above half the largest double sum to infinity, so the midpoint is taken without the sum."""
    price = price_from_snapshot(_snap(last=NAN, bid=bid, ask=ask, close=90.0))
    assert price is not None and math.isfinite(price) and bid <= price <= ask and price < UNSET


def test_an_ordinary_quote_is_priced_at_the_sum_halved_as_before():
    """... and only then: `bid + (ask - bid) / 2` differs from `(bid + ask) / 2` in the last bit for some
    ordinary quotes (17 of 200,000 two-decimal quotes measured), and a snapshot that holds no sentinel
    is priced as it was."""
    import random
    rng = random.Random(159)
    differ = 0
    for _ in range(20_000):
        bid = round(rng.uniform(0.01, 1000.0), 2)
        ask = round(bid + rng.uniform(0.0, 1.0), 2)
        differ += (bid + ask) / 2.0 != bid + (ask - bid) / 2.0
        assert price_from_snapshot(_snap(bid=bid, ask=ask)) == (bid + ask) / 2.0
    assert differ > 0                                # the two formulas are told apart by this sample


def test_a_name_whose_every_field_is_the_unset_sentinel_refuses_the_plan_as_unpriceable(tmp_duckdb_path):
    """Rule 3: None is what the planner refuses - for a target that is not held as for one that is - and
    the adapter says None, not 1.8e308, to whoever asks (`status` prints what it is told)."""
    all_unset = {'last': UNSET, 'bid': UNSET, 'ask': UNSET, 'close': UNSET}
    snapshots = dict(THREE_SOURCES, NVDA=all_unset)
    gateway = _gateway(tmp_duckdb_path, snapshots=snapshots)
    assert gateway.price('NVDA') is None
    assert gateway.price_many(['AAPL', 'NVDA']) == {'AAPL': 200.0, 'NVDA': None}
    targets = validate_targets(make_doc(weights={'AAPL': 0.5, 'MSFT': 0.3, 'NVDA': 0.1}))
    with pytest.raises(Refusal) as refusal:
        make_plan(targets, gateway, today=TODAY)
    assert refusal.value.code == 'UNPRICEABLE' and 'NVDA' in refusal.value.message


def test_a_real_quote_beside_an_unset_last_sizes_the_order_at_the_midpoint(tmp_duckdb_path):
    """What the decision newly permits: the sentinel in one field does not spoil the snapshot. AAPL has
    no last trade (unset) and a real quote of 249 / 251: 20 shares of a $5,000 target at 250. MSFT's ask
    is unset beside a real bid: one side is no quote, so the close (300) - 10 shares of $3,000."""
    snapshots = {'AAPL': {'last': UNSET, 'bid': 249.0, 'ask': 251.0, 'close': 100.0},
                 'MSFT': {'last': NAN, 'bid': 399.0, 'ask': UNSET, 'close': 300.0}}
    targets = validate_targets(make_doc(weights={'AAPL': 0.5, 'MSFT': 0.3}))
    plan = make_plan(targets, _gateway(tmp_duckdb_path, snapshots=snapshots), today=TODAY)
    assert sorted((o.symbol, o.action, o.quantity, o.price) for o in plan.orders) == [
        ('AAPL', 'BUY', 20, 250.0), ('MSFT', 'BUY', 10, 300.0)]


def test_control_the_same_held_name_at_a_real_price_is_left_alone(tmp_duckdb_path):
    """The scenario above with a real price: AAPL is on target and nothing is planned for it."""
    targets = validate_targets(make_doc(weights={'AAPL': 0.5, 'MSFT': 0.3}))
    gateway = _gateway(tmp_duckdb_path, snapshots={'AAPL': {'last': 200.0}, 'MSFT': {'last': 400.0}},
                       positions=[('AAPL', 'STK', 25.0), ('MSFT', 'STK', 7.0)])
    gateway.record_fills([_journal_row('seed-aapl', 'AAPL', 25.0), _journal_row('seed-msft', 'MSFT', 7.0)])
    plan = make_plan(targets, gateway, today=TODAY)
    assert plan.holdings == {'AAPL': 25, 'MSFT': 7} and plan.orders == ()


# BUG-136: the planner's own rule. A magnitude of 1e300 or more is "could not be read", not a price.

def _sleeve_of_two(tmp_duckdb_path, snapshots, weights):
    gateway = _gateway(tmp_duckdb_path, snapshots=snapshots, positions=[('AAPL', 'STK', 25.0), ('MSFT', 'STK', 7.0)])
    gateway.record_fills([_journal_row('seed-aapl', 'AAPL', 25.0), _journal_row('seed-msft', 'MSFT', 7.0)])
    return validate_targets(make_doc(weights=weights)), gateway


@pytest.mark.parametrize('aapl', [
    {'last': UNSET},                                              # the sentinel as the last trade
    {'last': NAN, 'close': UNSET},                                # ... as the previous close
    {'last': NAN, 'bid': 199.0, 'ask': UNSET},                    # ... as one side: a midpoint of half a sentinel
    {'last': 1e300},                                              # the bound itself
])
def test_a_held_name_whose_price_could_not_be_read_refuses_the_plan_and_names_it(tmp_duckdb_path, aapl):
    """Not "nothing planned for AAPL": the whole plan is refused UNPRICEABLE, naming the name and only
    that name, with nothing sized - where it used to be SELL 25 AAPL at a notional of infinity."""
    targets, gateway = _sleeve_of_two(tmp_duckdb_path, {'AAPL': aapl, 'MSFT': {'last': 400.0}},
                                      {'AAPL': 0.5, 'MSFT': 0.3})
    # The control, as merged beside unit D122 (BUG-159, decision 70; on the trunk before this unit): the
    # adapter itself now answers None for a field that holds the sentinel and takes no midpoint from one
    # sentinel side, so it hands the planner a number of 1e300 or more only in the last row. This unit
    # (C4) was built where the adapter handed the sentinel on in all four, and the control read
    # `gateway.price('AAPL') >= 1e300`. The planner's own bound over the sentinel and half of it is held
    # on the pure sizing function, two tests below.
    handed_on = gateway.price('AAPL')
    if aapl == {'last': 1e300}:
        assert handed_on == 1e300, 'control: the adapter hands the planner that number'
    else:
        assert handed_on is None, 'control: the adapter (D122) hands the planner no price for a sentinel'
    with pytest.raises(Refusal) as refusal:
        make_plan(targets, gateway, today=TODAY)
    assert refusal.value.code == 'UNPRICEABLE'
    assert refusal.value.message == 'no usable price for AAPL — nothing sized'


def test_a_target_that_is_not_held_and_priced_at_the_sentinel_refuses_instead_of_silently_not_buying(
        tmp_duckdb_path):
    """floor(1,000 / 1.797e308) is 0 shares: NVDA's buy used to be left out of a plan that was produced."""
    snapshots = {'AAPL': {'last': 200.0}, 'MSFT': {'last': 400.0}, 'NVDA': {'last': UNSET}}
    targets, gateway = _sleeve_of_two(tmp_duckdb_path, snapshots, {'AAPL': 0.5, 'MSFT': 0.3, 'NVDA': 0.1})
    with pytest.raises(Refusal) as refusal:
        make_plan(targets, gateway, today=TODAY)
    assert (refusal.value.code, refusal.value.message) == ('UNPRICEABLE', 'no usable price for NVDA — nothing sized')


def test_the_bound_on_a_price_is_1e300_and_everything_below_it_is_still_a_price():
    """The boundary, on the pure sizing function: one float below 1e300 is sized (to zero shares - a
    price nobody will see, but a number), 1e300 and everything above it refuses."""
    from trader.rebalance.plan import size_orders
    targets = validate_targets(make_doc(weights={'AAPL': 0.5}))
    below = math.nextafter(1e300, 0.0)
    plan = size_orders(targets, {}, {'AAPL': below})
    assert plan.orders == () and plan.gross_exposure_after == 0.0
    for not_a_price in (1e300, math.nextafter(1e300, INF), UNSET / 2.0, UNSET, INF):
        with pytest.raises(Refusal) as refusal:
            size_orders(targets, {}, {'AAPL': not_a_price})
        assert refusal.value.code == 'UNPRICEABLE' and 'AAPL' in refusal.value.message
    # the largest price a US stock has printed is nowhere near the bound
    priced = size_orders(validate_targets(make_doc(weights={'AAPL': 0.9}, capital_usd=2_000_000.0)), {},
                         {'AAPL': 750_000.0})
    assert [(o.action, o.symbol, o.quantity) for o in priced.orders] == [('BUY', 'AAPL', 2)]


# ---------------------------------------------------------------------------
# Through the adapter and the planner: the order QUANTITY follows the documented price
# ---------------------------------------------------------------------------

def _journal_row(exec_id, ticker, quantity):
    from trader.rebalance.ports import Fill
    return Fill(sleeve='s2p', ticker=ticker, trade_date=dt.date(2026, 9, 1), quantity=quantity, price=100.0,
                commission=None, exec_id=exec_id, order_id='1', proposal_id=1,
                recorded_at=dt.datetime(2026, 9, 1, 15, 0, tzinfo=UTC))


def _gateway(duckdb_path, *, snapshots, positions=(), rows=(), exec_snapshot=None) -> SdkGateway:
    frame = pd.DataFrame([{'symbol': s, 'secType': t, 'position': q} for s, t, q in positions])
    return SdkGateway(FakeMMR(list(rows), frame, dict(snapshots), duckdb_path=duckdb_path,
                              exec_snapshot=exec_snapshot))


# AAPL trades: last 200 (25 shares of a $5,000 target), midpoint 250 (20), close 100 (50).
# MSFT has no last trade: midpoint 400 (7 shares of $3,000), close 300 (10).
# NVDA has neither: close 120 (8 shares of $1,000).
THREE_SOURCES = {
    'AAPL': {'last': 200.0, 'bid': 249.0, 'ask': 251.0, 'close': 100.0},
    'MSFT': {'last': NAN, 'bid': 399.0, 'ask': 401.0, 'close': 300.0},
    'NVDA': {'last': -1.0, 'bid': -1.0, 'ask': -1.0, 'close': 120.0},
}


def test_every_order_of_a_plan_is_sized_at_the_documented_price(tmp_duckdb_path):
    targets = validate_targets(make_doc(weights={'AAPL': 0.5, 'MSFT': 0.3, 'NVDA': 0.1}))
    gateway = _gateway(tmp_duckdb_path, snapshots=THREE_SOURCES)
    plan = make_plan(targets, gateway, today=TODAY)
    assert sorted((o.symbol, o.action, o.quantity, o.price) for o in plan.orders) == [
        ('AAPL', 'BUY', 25, 200.0), ('MSFT', 'BUY', 7, 400.0), ('NVDA', 'BUY', 8, 120.0)]
    assert plan.gross_exposure_after == pytest.approx(25 * 200.0 + 7 * 400.0 + 8 * 120.0)


def test_one_name_and_a_list_of_names_are_priced_alike_on_the_us_listing(tmp_duckdb_path):
    gateway = _gateway(tmp_duckdb_path, snapshots=THREE_SOURCES)
    one_by_one = {name: gateway.price(name) for name in THREE_SOURCES}
    assert one_by_one == {'AAPL': 200.0, 'MSFT': 400.0, 'NVDA': 120.0}
    assert gateway._mmr.last_snapshot_kw == {'exchange': 'SMART', 'currency': 'USD'}
    assert gateway.price_many(['NVDA', 'AAPL', 'MSFT', 'GONE']) == {**one_by_one, 'GONE': None}
    assert gateway._mmr.last_snapshot_kw == {'exchange': 'SMART', 'currency': 'USD'}


def test_a_name_with_nothing_usable_refuses_the_plan_rather_than_being_sized_from_one_side(tmp_duckdb_path):
    snapshots = dict(THREE_SOURCES, NVDA={'last': NAN, 'bid': 119.0, 'ask': NAN, 'close': NAN})
    targets = validate_targets(make_doc(weights={'AAPL': 0.5, 'MSFT': 0.3, 'NVDA': 0.1}))
    with pytest.raises(Refusal) as refusal:
        make_plan(targets, _gateway(tmp_duckdb_path, snapshots=snapshots), today=TODAY)
    assert refusal.value.code == 'UNPRICEABLE' and 'NVDA' in refusal.value.message


# ---------------------------------------------------------------------------
# The IB book the holdings are clamped to
# ---------------------------------------------------------------------------

def _book(lines, duckdb_path='') -> SdkGateway:
    return _gateway(duckdb_path, snapshots={}, positions=lines)


def test_a_positions_read_that_returns_nothing_raises_it_is_never_a_flat_book():
    """ports.Broker: "Must raise (not return empty, not return what a cache holds) when the read fails or
    was not complete". The fake with no frame is a trader whose position read did not complete."""
    mmr = FakeMMR([], None, {})
    with pytest.raises(ConnectionError) as failure:
        SdkGateway(mmr).stock_positions()
    assert 'the IB position read is not complete' in str(failure.value)
    assert mmr.calls == [('execution_snapshot', '', [])]


def test_an_unreadable_book_refuses_the_plan_through_the_adapter(tmp_duckdb_path):
    gateway = SdkGateway(FakeMMR([], None, {'AAPL': {'last': 200.0}}, duckdb_path=tmp_duckdb_path))
    with pytest.raises(Refusal) as refusal:
        make_plan(validate_targets(make_doc(weights={'AAPL': 0.5})), gateway, today=TODAY)
    assert refusal.value.code == 'IB_UNREADABLE' and 'is not complete' in refusal.value.message
    assert gateway._mmr.calls == ['_proposal_store', ('execution_snapshot', '', [])]     # nothing priced


def test_only_stock_lines_are_the_book_summed_per_upper_cased_symbol():
    book = _book([('aapl', 'STK', 25.0), ('MSFT', 'STK', 7.0), ('EUR', 'CASH', 20_000.0), ('AAPL', 'STK', 5.0),
                  ('AAPL', 'OPT', 3.0), ('ES', 'FUT', 2.0), ('MSFT', 'STK', -2.0)]).stock_positions()
    assert book == {'AAPL': 30.0, 'MSFT': 5.0}


@pytest.mark.parametrize('size', [NAN, INF, -INF, None])
def test_a_size_ib_did_not_report_as_a_number_never_arrives_as_one(size):
    """The runtime's snapshot carries NaN for a position ib_async reports without a size
    (ib_compat.num(None)). Reading it as 0 would say "IB shows none"; reading it as anything finite would
    be inventing a size; handing the NaN on left it to every reader to notice (BUG-18: the planner read
    it as "IB shows none" and bought the name again). The adapter raises, naming the symbol."""
    with pytest.raises(ValueError) as failure:
        _book([('AAPL', 'STK', size), ('MSFT', 'STK', 7.0)]).stock_positions()
    said = 'nan' if size is None else repr(size)             # the frame the fake is built from holds None as NaN
    assert str(failure.value).startswith(f'AAPL: IB reports a position size of {said}, which is not a finite number')


def test_one_unreadable_line_makes_the_whole_name_unreadable_not_the_sum_of_the_rest():
    with pytest.raises(ValueError, match='^AAPL: IB reports a position size of nan'):
        _book([('AAPL', 'STK', 25.0), ('AAPL', 'STK', NAN), ('MSFT', 'STK', 7.0)]).stock_positions()
    # ... and a size that is not a stock's is not read at all: a cash line without one spoils nothing
    assert _book([('AAPL', 'STK', 25.0), ('EUR', 'CASH', NAN)]).stock_positions() == {'AAPL': 25.0}


def test_a_name_with_an_unreadable_line_is_neither_held_nor_sold(tmp_duckdb_path):
    """The journal says 25 AAPL and AAPL has left the targets. One of IB's two AAPL lines has no size, so
    what the account holds is not known: nothing may be sold against it. (Refusing the whole plan is the
    other right answer - what BUG-18's fix may do.)"""
    gateway = _gateway(tmp_duckdb_path, snapshots={'AAPL': {'last': 200.0}, 'MSFT': {'last': 400.0}},
                       positions=[('AAPL', 'STK', 25.0), ('AAPL', 'STK', NAN), ('MSFT', 'STK', 7.0)])
    gateway.record_fills([_journal_row('seed-aapl', 'AAPL', 25.0), _journal_row('seed-msft', 'MSFT', 7.0)])
    try:
        plan = make_plan(validate_targets(make_doc(weights={'MSFT': 0.3})), gateway, today=TODAY)
    except Refusal:
        return
    assert 'AAPL' not in plan.holdings and plan.holdings == {'MSFT': 7}
    assert all(order.symbol != 'AAPL' for order in plan.orders)
    assert any('AAPL' in warning for warning in plan.warnings)


def test_a_size_that_is_not_a_number_at_all_refuses_the_plan(tmp_duckdb_path):
    gateway = _gateway(tmp_duckdb_path, snapshots={'AAPL': {'last': 200.0}},
                       positions=[('AAPL', 'STK', 'n/a')])
    with pytest.raises(ValueError):
        gateway.stock_positions()
    with pytest.raises(Refusal) as refusal:
        make_plan(validate_targets(make_doc(weights={'AAPL': 0.5})), gateway, today=TODAY)
    assert refusal.value.code == 'IB_UNREADABLE'


# ---------------------------------------------------------------------------
# Broker evidence: what the adapter makes of numbers it cannot read
# ---------------------------------------------------------------------------

UNREADABLE = [NAN, INF, -INF, None, 'x', '']


def _sleeve(duckdb_path, reply) -> SdkGateway:
    """One EXECUTED AAPL BUY 25 (order 901) in sleeve_s2p, with the given execution_snapshot reply."""
    rows = [_row(1, 'AAPL', 'BUY', 25, 'EXECUTED', meta={'submission_quantity': 25.0}, order_ids=[901])]
    return _gateway(duckdb_path, snapshots={'AAPL': {'last': 200.0}}, positions=[('AAPL', 'STK', 25.0)],
                    rows=rows, exec_snapshot=reply)


def _refuses(action) -> bool:
    try:
        action()
    except Refusal:
        return True
    return False


@pytest.mark.parametrize('field', ['totalQuantity', 'cumQty'])
@pytest.mark.parametrize('value', UNREADABLE)
def test_a_quantity_the_broker_did_not_report_reads_as_zero_which_the_ports_define_as_not_reported(field, value):
    """ports.OrderObservation.total_quantity and ports.Execution.cum_qty: "(0 = not reported)"."""
    if field == 'totalQuantity':
        evidence = evidence_from_snapshot(snapshot_reply(
            orders=[order_row(901, 'AAPL', 'BUY', 'Submitted', filled=0.0, totalQuantity=value)]), [901])
        assert evidence.orders[0].total_quantity == 0.0
    else:
        row = receipt_row('e1', 901, 25.0, 200.0)
        row['cumQty'] = value
        evidence = evidence_from_snapshot(snapshot_reply(executions=[row]), [901])
        assert evidence.executions[0].cum_qty == 0.0


def test_a_row_that_leaves_the_quantities_out_reads_as_not_reported():
    order = order_row(901, 'AAPL', 'BUY', 'Submitted', filled=0.0)
    del order['totalQuantity']
    receipt = receipt_row('e1', 901, 25.0, 200.0)
    del receipt['cumQty']
    evidence = evidence_from_snapshot(snapshot_reply(orders=[order], executions=[receipt]), [901])
    assert evidence.orders[0].total_quantity == 0.0 and evidence.executions[0].cum_qty == 0.0


@pytest.mark.parametrize('value', UNREADABLE + [0.0, -1.0, UNSET])
def test_a_receipt_price_that_is_not_a_price_is_stored_as_unknown_and_the_fill_is_still_journaled(
        tmp_duckdb_path, value):
    reply = snapshot_reply(orders=[order_row(901, 'AAPL', 'BUY', 'Filled', filled=25.0)],
                           executions=[receipt_row('e1', 901, 25.0, value)])
    assert evidence_from_snapshot(reply, [901]).executions[0].price is None
    gateway = _sleeve(tmp_duckdb_path, reply)
    report = reconcile_sleeve('s2p', gateway)
    assert report.inserted == 1 and report.holdings == {'AAPL': 25.0}
    (journaled,) = report.matched
    assert journaled.price is None and journaled.quantity == 25.0


@pytest.mark.parametrize('field', ['shares', 'cumQty'])
@pytest.mark.parametrize('value', UNREADABLE)
def test_a_receipt_whose_quantities_cannot_be_read_journals_nothing(tmp_duckdb_path, field, value):
    row = receipt_row('e1', 901, 25.0, 200.0)
    row[field] = value
    reply = snapshot_reply(orders=[order_row(901, 'AAPL', 'BUY', 'Filled', filled=25.0)], executions=[row])
    gateway = _sleeve(tmp_duckdb_path, reply)
    with pytest.raises(Refusal) as refusal:
        reconcile_sleeve('s2p', gateway)
    assert refusal.value.code == 'EXECUTIONS_INCOMPLETE' and gateway.sleeve_holdings('s2p') == {}


@pytest.mark.parametrize('filled', UNREADABLE + [0.0, 25.0])
def test_a_row_that_does_not_say_its_fill_quantity_is_known_is_unknown_and_refuses(tmp_duckdb_path, filled):
    """A missing ``fillQuantityKnown`` reads as False: an old server, or a row the tracker restored."""
    row = order_row(901, 'AAPL', 'BUY', 'Submitted', filled=filled, totalQuantity=25.0)
    del row['fillQuantityKnown']
    reply = snapshot_reply(orders=[row])
    assert evidence_from_snapshot(reply, [901]).orders[0].fill_quantity_known is False
    gateway = _sleeve(tmp_duckdb_path, reply)
    with pytest.raises(Refusal) as refusal:
        reconcile_sleeve('s2p', gateway)
    assert refusal.value.code == 'EXECUTIONS_INCOMPLETE'
    assert 'cannot establish the fill quantity' in refusal.value.message
    assert gateway.sleeve_holdings('s2p') == {}


@pytest.mark.parametrize('filled', UNREADABLE)
def test_an_unreadable_fill_quantity_the_tracker_marked_unknown_refuses(tmp_duckdb_path, filled):
    reply = snapshot_reply(orders=[order_row(901, 'AAPL', 'BUY', 'Unknown', filled=filled, known=False,
                                             totalQuantity=25.0)])
    assert _refuses(lambda: reconcile_sleeve('s2p', _sleeve(tmp_duckdb_path, reply)))


@pytest.mark.parametrize('filled', UNREADABLE)
def test_an_unreadable_fill_quantity_is_never_evidence_that_nothing_filled(tmp_duckdb_path, filled):
    reply = snapshot_reply(orders=[order_row(901, 'AAPL', 'BUY', 'Submitted', filled=filled, known=True,
                                             totalQuantity=25.0)])
    assert _refuses(lambda: reconcile_sleeve('s2p', _sleeve(tmp_duckdb_path, reply)))


# BUG-137: the adapter's own rule. "Known" is the row's word AND a number that reads.

@pytest.mark.parametrize('status', ['Submitted', 'Cancelled', 'Inactive', 'Filled'])
@pytest.mark.parametrize('filled', UNREADABLE)
def test_a_row_that_vouches_for_a_fill_quantity_it_does_not_carry_is_unknown_and_journals_nothing(
        tmp_duckdb_path, tmp_path, status, filled):
    """The row says ``fillQuantityKnown`` beside a ``filled`` that is None, NaN, an infinity or text. It
    reaches the matcher as what it is - a vouched-for quantity that is not a number - and not as "0,
    known": the matcher's own rule for that (spec: test_regression_bug_a_non_finite_broker_fill_quantity_
    is_not_evidence) refuses, so `reconcile` answers EXECUTIONS_INCOMPLETE with nothing journaled, and a
    live `propose` answers JOURNAL_UNCONFIRMED and proposes nothing. Also for an order that is OVER
    (Cancelled / Inactive), the state in which nothing else held the next batch off and the order's
    shares were bought again."""
    reply = snapshot_reply(orders=[order_row(901, 'AAPL', 'BUY', status, filled=filled, known=True,
                                             totalQuantity=25.0)])
    observation, = evidence_from_snapshot(reply, [901]).orders
    assert observation.fill_quantity_known is True and math.isnan(observation.filled)
    gateway = _sleeve(tmp_duckdb_path, reply)
    with pytest.raises(Refusal) as refusal:
        reconcile_sleeve('s2p', gateway)
    assert refusal.value.code == 'EXECUTIONS_INCOMPLETE'
    assert 'order 901 (proposal #1): the broker tracker reports a fill quantity that is not a finite number' \
        in refusal.value.message
    assert gateway.sleeve_holdings('s2p') == {}
    with pytest.raises(Refusal) as unconfirmed:
        check_journal_current('s2p', gateway)
    assert unconfirmed.value.code == 'JOURNAL_UNCONFIRMED'
    targets = write_targets(tmp_path, make_doc(weights={'AAPL': 0.5}))
    code = main(['propose', str(targets), '--today', '2026-09-29'], gateway_factory=lambda: gateway,
                limits=PositionLimits(), out=io.StringIO())
    assert code == 1 and 'propose' not in gateway._mmr.calls


@pytest.mark.parametrize('filled, reads', [(0.0, 0.0), (10.0, 10.0), ('10', 10.0), (Decimal('25'), 25.0),
                                           (0, 0.0)])
def test_a_fill_quantity_that_reads_as_a_number_is_known_when_the_row_says_so_and_only_then(filled, reads):
    """The other side of the rule: a readable number is not made unknown, and a readable number the
    row does not vouch for is not made known."""
    def observed(known):
        row = order_row(901, 'AAPL', 'BUY', 'Submitted', filled=filled, known=known, totalQuantity=25.0)
        observation, = evidence_from_snapshot(snapshot_reply(orders=[row]), [901]).orders
        return observation.fill_quantity_known, observation.filled
    assert observed(True) == (True, reads) and observed(False) == (False, reads)


@pytest.mark.parametrize('filled', UNREADABLE)
def test_a_row_that_does_not_vouch_keeps_its_zero_and_refuses_on_the_flag(filled):
    """Only a VOUCHED-FOR quantity is handed on as "not a number". A row that does not vouch is refused
    for that, with the message the operator knows, whatever its number reads as."""
    row = order_row(901, 'AAPL', 'BUY', 'Unknown', filled=filled, known=False, totalQuantity=25.0)
    observation, = evidence_from_snapshot(snapshot_reply(orders=[row]), [901]).orders
    assert (observation.fill_quantity_known, observation.filled) == (False, 0.0)


def test_one_unreadable_row_beside_a_readable_one_for_the_same_order_refuses(tmp_duckdb_path):
    """Two rows for order 901: Filled 25 with its receipt, and one that vouches for a quantity it does
    not carry. It used to be journaled on the first row's word (the second read "0, known")."""
    rows = [order_row(901, 'AAPL', 'BUY', 'Filled', filled=25.0, known=True, totalQuantity=25.0),
            order_row(901, 'AAPL', 'BUY', 'Submitted', filled=NAN, known=True, totalQuantity=25.0)]
    reply = snapshot_reply(orders=rows, executions=[receipt_row('e1', 901, 25.0, 200.0)])
    gateway = _sleeve(tmp_duckdb_path, reply)
    with pytest.raises(Refusal) as refusal:
        reconcile_sleeve('s2p', gateway)
    assert refusal.value.code == 'EXECUTIONS_INCOMPLETE' and gateway.sleeve_holdings('s2p') == {}
    control = snapshot_reply(orders=rows[:1], executions=[receipt_row('e1', 901, 25.0, 200.0)])
    assert reconcile_sleeve('s2p', _sleeve(tmp_duckdb_path, control)).holdings == {'AAPL': 25.0}


def test_control_a_known_zero_fill_is_evidence_that_nothing_filled(tmp_duckdb_path):
    """The scenario above with a readable number: a working order that has filled nothing resolves."""
    reply = snapshot_reply(orders=[order_row(901, 'AAPL', 'BUY', 'Submitted', filled=0.0, known=True,
                                             totalQuantity=25.0)])
    report = reconcile_sleeve('s2p', _sleeve(tmp_duckdb_path, reply))
    assert report.matched == () and [u.order_id for u in report.unfilled] == [901]
    assert [(w.order_id, w.filled, w.total_quantity) for w in report.working] == [(901, 0.0, 25.0)]


# ---------------------------------------------------------------------------
# "Copied, never inferred": what a snapshot does not say is not read into it by what else it says
# ---------------------------------------------------------------------------
#
# evidence_from_snapshot: "Completeness flags ... are copied, never inferred: a missing key reads as
# False", and the same holds of an order row's `fillQuantityKnown` ("an old server, or a row the tracker
# restored"). Until the third review the two tests of that row held it at ONE status each - `Submitted`
# with the key absent, `Unknown` with the flag False - and no test in the suite gave the adapter a row
# whose status says the order is OVER and whose fill quantity nobody vouches for. `known = flag or
# status == 'Filled'` passed everything. With it a Filled row that vouches for no quantity (its `filled`
# then reads as 0) and has no receipt resolves as "positively unfilled": nothing is journaled, reconcile
# does not refuse, and the next plan buys the order again.

# Every status ib_async can hand the tracker for an order - read off ib_async itself, so that a status it
# adds is a row of the table below - with the tracker's own `Unknown`, and none.
ORDER_STATUSES = sorted(value for name, value in vars(ib_async.OrderStatus).items()
                        if isinstance(value, str) and name[:1].isupper()) + ['Unknown', '']
DOES_NOT_VOUCH = {'the key is absent': MISSING, 'the flag is False': False, 'the flag is None': None}
# What else the row and the snapshot can say that looks like a settled fill: (the row's `filled`, receipts)
LOOKS_SETTLED = {
    'nothing filled is reported and there is no receipt': (0.0, []),
    'the fill is unreadable and there is no receipt': (None, []),
    'the whole order is reported filled, with no receipt': (25.0, []),
    'the whole order is reported filled and its receipt is there': (25.0, [('e1', 901, 25.0, 200.0)]),
    # Until the verifier of the follow-up, no row of this table - and no row of any test - carried an
    # `avgFillPrice` other than the 0.0 `order_row` writes, and `known = flag or avgFillPrice > 0` passed
    # everything. A price is what the tracker's own "I cannot vouch for this quantity" rows carry (they are
    # built by the real tracker further down): a LOWER BOUND of the fill with the price it was seen at, or
    # a `Filled` that came with a price and no quantity. The third element is what else the row says.
    'a lower bound of the fill is reported at a price, and the receipt for that much is there': (
        10.0, [('e1', 901, 10.0, 200.0)], {'avgFillPrice': 200.0, 'brokerStatus': 'Filled', 'remaining': None}),
    'nothing filled is reported, at a price, and there is no receipt': (
        0.0, [], {'avgFillPrice': 200.0, 'brokerStatus': 'Filled', 'remaining': None}),
    'the whole order is reported filled at a price and its receipt is there': (
        25.0, [('e1', 901, 25.0, 200.0)], {'avgFillPrice': 200.0}),
}


def _order_row_that(status, flag, filled, **over) -> dict:
    """Order 901, BUY 25 AAPL, as the tracker writes a row - `remaining` 0 and the whole quantity as
    `totalQuantity`, so the row looks as finished as a row can - with ``flag`` for `fillQuantityKnown`
    (MISSING: the key is not there)."""
    row = order_row(901, 'AAPL', 'BUY', status, filled=filled, totalQuantity=25.0, **over)
    if flag is MISSING:
        del row['fillQuantityKnown']
    else:
        row['fillQuantityKnown'] = flag
    return row


def test_the_statuses_of_the_table_are_ib_asyncs_and_include_every_one_that_says_an_order_is_over():
    """The list is read off ib_async: this is what it must at least hold, whatever a later version adds."""
    from trader.rebalance.ports import TERMINAL_ORDER_STATUSES
    assert {'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'} == set(TERMINAL_ORDER_STATUSES) < set(ORDER_STATUSES)
    assert {'Submitted', 'PreSubmitted', 'PendingSubmit', 'PendingCancel', 'ApiPending', 'ValidationError',
            'Disconnected', 'Unknown', ''} < set(ORDER_STATUSES)
    assert len(ORDER_STATUSES) == len(set(ORDER_STATUSES)) >= 14


@pytest.mark.parametrize('vouching', list(DOES_NOT_VOUCH))
@pytest.mark.parametrize('status', ORDER_STATUSES)
def test_a_row_that_does_not_vouch_for_its_fill_quantity_settles_nothing_whatever_its_status_says(
        tmp_path, tmp_duckdb_path, status, vouching):
    """The table the review asked for (Filled / Cancelled / Submitted x absent / False) and the rest of
    it: every status, the three ways a row can fail to vouch, and four things the row and the receipts
    can say beside it. For each: the observation is `fill_quantity_known is False`; reconcile refuses and
    journals nothing; the journal check does not call the sleeve current; and `propose` - which under an
    inferred "known" finds an empty journal beside 25 AAPL at the broker and buys them again - creates
    nothing. (Seven things since the second round of the follow-up: three of them with a PRICE on the
    row - see LOOKS_SETTLED. `Unknown` x "the flag is False" x the first of those three is, key for key,
    the row the tracker restores from a checkpoint.)"""
    targets = write_targets(tmp_path, make_doc(weights={'AAPL': 0.5}))                # 25 AAPL of $10,000
    for looks, (filled, receipts, *also) in LOOKS_SETTLED.items():
        reply = snapshot_reply(orders=[_order_row_that(status, DOES_NOT_VOUCH[vouching], filled, **dict(*also))],
                               executions=[receipt_row(*receipt) for receipt in receipts])
        (observation,) = evidence_from_snapshot(reply, [901]).orders
        assert observation.fill_quantity_known is False, looks
        assert (observation.status, observation.total_quantity) == (status, 25.0)
        gateway = _sleeve(tmp_duckdb_path, reply)
        with pytest.raises(Refusal) as refusal:
            reconcile_sleeve('s2p', gateway)
        assert refusal.value.code == 'EXECUTIONS_INCOMPLETE', looks
        assert 'cannot establish the fill quantity' in refusal.value.message, looks
        with pytest.raises(Refusal) as refusal:
            check_journal_current('s2p', gateway)
        assert refusal.value.code == 'JOURNAL_UNCONFIRMED', looks
        code = main(['propose', str(targets), '--today', '2026-09-29'], gateway_factory=lambda: gateway,
                    limits=PositionLimits(), out=io.StringIO())
        assert code == 1 and 'propose' not in gateway._mmr.calls, f'{looks}: the order was proposed again'
        assert gateway.sleeve_holdings('s2p') == {}, looks


@pytest.mark.parametrize('status, filled, receipts, journaled', [
    ('Filled', 25.0, [('e1', 901, 25.0, 200.0)], {'AAPL': 25.0}),
    ('Cancelled', 0.0, [], {}),
    ('Inactive', 0.0, [], {}),
    ('Submitted', 0.0, [], {}),
    ('Unknown', 25.0, [('e1', 901, 25.0, 200.0)], {'AAPL': 25.0}),      # the flag is the tracker's word, not the status
    ('', 25.0, [('e1', 901, 25.0, 200.0)], {'AAPL': 25.0}),
])
def test_control_the_same_rows_settle_once_the_tracker_vouches_for_the_quantity(
        tmp_duckdb_path, status, filled, receipts, journaled):
    """Copied both ways: with `fillQuantityKnown: True` the same rows resolve - by their numbers and
    receipts, not by their status - so the refusals above are about the flag and nothing else."""
    reply = snapshot_reply(orders=[_order_row_that(status, True, filled)],
                           executions=[receipt_row(*receipt) for receipt in receipts])
    assert evidence_from_snapshot(reply, [901]).orders[0].fill_quantity_known is True
    gateway = _sleeve(tmp_duckdb_path, reply)
    report = reconcile_sleeve('s2p', gateway)
    assert report.inserted == len(receipts) and gateway.sleeve_holdings('s2p') == journaled


# ---------------------------------------------------------------------------
# ... and the rows the REAL tracker writes when it cannot vouch: they carry a price
# ---------------------------------------------------------------------------
#
# The rows of the table above are written by hand (`order_row`). These are written by production: the
# order tracker itself, fed ib_async's own objects, in each way it ends up holding a fill quantity it
# does not vouch for. Every one of them has `fillQuantityKnown: False` beside an `avgFillPrice` above
# zero - a number that says "something filled at this price", and exactly what an adapter must not turn
# into "and I know how much". With `known = flag or avgFillPrice > 0` the restored row below journals
# ten of twenty-five shares, reconcile does not refuse, and `propose` buys fifteen of them again; the
# `Filled` that came with a price and no quantity reads as "0 filled, known", nothing is journaled, and
# the whole order is bought again.

def _the_tracker_saw(*observations, restored=None) -> dict:
    """Order 901 - BUY 25 AAPL - as the real ``OrderLifecycleTracker`` holds it after ``observations``:
    (status, filled, average price), each as ib_async's ``OrderStatus`` reports it, in turn. With
    ``restored`` - the (cumulative quantity, notional) of the tracker's durable checkpoint - the row is
    what the tracker restores at its next start over the JSON it last wrote (``_restore_checkpoint``)."""
    from ib_async import Contract, Order, OrderStatus, Trade

    from trader.trading.order_lifecycle import OrderLifecycleTracker
    trade = Trade(contract=Contract(conId=265598, symbol='AAPL', secType='STK', exchange='SMART', currency='USD'),
                  order=Order(orderId=901, permId=9010, action='BUY', totalQuantity=25.0, orderType='MKT', tif='DAY',
                              account=ACCOUNT, orderRef='proposal'),
                  orderStatus=OrderStatus(orderId=901, status='PreSubmitted'), fills=[], log=[])
    tracker = OrderLifecycleTracker()
    try:
        for status, filled, average in observations:
            trade.orderStatus = OrderStatus(orderId=901, permId=9010, status=status, filled=filled,
                                            avgFillPrice=average)
            tracker.on_trade(trade)
        (row,) = tracker.snapshot()
    finally:
        tracker.close(timeout=0)
    return row if restored is None else OrderLifecycleTracker._restore_checkpoint(*restored, json.dumps(row))


def _unvouched(broker_status: str, filled: float) -> dict:
    """What every such row says, in the keys that matter here: a price, and no word for the quantity."""
    return dict(orderId=901, symbol='AAPL', action='BUY', account=ACCOUNT, status='Unknown', brokerStatus=broker_status,
                filled=filled, fillQuantityKnown=False, remaining=None, totalQuantity=25.0, avgFillPrice=200.0)


# how the tracker came to the row -> (what it observed, the checkpoint it restored, the row)
ROWS_THE_TRACKER_DOES_NOT_VOUCH_FOR = {
    # in one run of the tracker: a partial fill is seen, then a final status that reports LESS than it
    'ten filled at 200, then Filled with no quantity': (
        [('Submitted', 10.0, 200.0), ('Filled', None, None)], None, _unvouched('Filled', 10.0)),
    'ten filled at 200, then Cancelled reporting none': (
        [('Submitted', 10.0, 200.0), ('Cancelled', 0.0, 0.0)], None, _unvouched('Cancelled', 10.0)),
    'ten filled at 200, then Inactive reporting four': (
        [('Submitted', 10.0, 200.0), ('Inactive', 4.0, 199.0)], None, _unvouched('Inactive', 10.0)),
    # a final status that came with a price and no quantity at all
    'Filled at 200 with no quantity': ([('Filled', None, 200.0)], None, _unvouched('Filled', 0.0)),
    # across a restart: the durable checkpoint says ten at 200, the JSON beside it says less
    'a checkpoint of ten at 200 restored over a row written before any fill': (
        [('Submitted', 0.0, 0.0)], (10.0, 2000.0), _unvouched('Submitted', 10.0)),
    'a checkpoint of ten at 200 restored over a Filled row that says nothing filled': (      # the verifier's row
        [('Filled', None, None)], (10.0, 2000.0), _unvouched('Filled', 10.0)),
}
RECEIPTS_BESIDE_IT = {
    'no receipt': lambda filled: [],
    'the receipt for what the row says filled': lambda filled: [('e1', 901, filled, 200.0)],
    'receipts for the whole order': lambda filled: [('e1', 901, 10.0, 200.0), ('e2', 901, 15.0, 200.5, 25.0)],
}
# every row with every kind of receipt - less "the receipt for what the row says filled" where it says none
UNVOUCHED_WITH_RECEIPTS = [(how, receipts) for how, (_, _, row) in ROWS_THE_TRACKER_DOES_NOT_VOUCH_FOR.items()
                           for receipts in RECEIPTS_BESIDE_IT if row['filled'] or 'what the row says' not in receipts]


@pytest.mark.parametrize('how', list(ROWS_THE_TRACKER_DOES_NOT_VOUCH_FOR))
def test_the_rows_are_what_the_real_tracker_writes_a_price_and_no_word_for_the_quantity(how):
    """The fixture, before what is asked of it: built by the tracker, not by this file."""
    observations, restored, expected = ROWS_THE_TRACKER_DOES_NOT_VOUCH_FOR[how]
    row = _the_tracker_saw(*observations, restored=restored)
    assert {key: row[key] for key in expected} == expected
    assert row['avgFillPrice'] > 0 and row['fillQuantityKnown'] is False and row['permId'] == 9010


@pytest.mark.parametrize('how, receipts', UNVOUCHED_WITH_RECEIPTS)
def test_a_row_the_tracker_does_not_vouch_for_settles_nothing_whatever_price_it_carries(
        tmp_path, tmp_duckdb_path, how, receipts):
    """IB holds the 25 AAPL the order bought; the journal holds none. Whatever the row's price, lower
    bound and receipts add up to: the observation is `fill_quantity_known is False`, reconcile refuses
    and journals nothing, the journal check does not call the sleeve current, and `propose` creates
    nothing - it does not buy the difference between a lower bound and the target."""
    observations, restored, expected = ROWS_THE_TRACKER_DOES_NOT_VOUCH_FOR[how]
    beside = RECEIPTS_BESIDE_IT[receipts](expected['filled'])
    reply = snapshot_reply(orders=[_the_tracker_saw(*observations, restored=restored)],
                           executions=[receipt_row(*receipt) for receipt in beside])
    (observation,) = evidence_from_snapshot(reply, [901]).orders
    assert observation.fill_quantity_known is False, 'a price on the row was read as a known fill quantity'
    assert (observation.status, observation.filled, observation.total_quantity) == ('Unknown', expected['filled'], 25.0)
    gateway = _sleeve(tmp_duckdb_path, reply)
    with pytest.raises(Refusal) as refusal:
        reconcile_sleeve('s2p', gateway)
    assert refusal.value.code == 'EXECUTIONS_INCOMPLETE'
    assert 'cannot establish the fill quantity' in refusal.value.message
    with pytest.raises(Refusal) as refusal:
        check_journal_current('s2p', gateway)
    assert refusal.value.code == 'JOURNAL_UNCONFIRMED'
    targets = write_targets(tmp_path, make_doc(weights={'AAPL': 0.5}))                # 25 AAPL of $10,000
    code = main(['propose', str(targets), '--today', '2026-09-29'], gateway_factory=lambda: gateway,
                limits=PositionLimits(), out=io.StringIO())
    assert code == 1 and 'propose' not in gateway._mmr.calls, (
        f'proposed {getattr(gateway._mmr, "last_propose", {}).get("quantity")} AAPL beside the 25 the account holds')
    assert gateway.sleeve_holdings('s2p') == {}


@pytest.mark.parametrize('observations, receipts, journaled', [
    ([('Filled', 25.0, 200.0)], [('e1', 901, 25.0, 200.0)], {'AAPL': 25.0}),
    ([('Submitted', 10.0, 200.0)], [('e1', 901, 10.0, 200.0)], {'AAPL': 10.0}),           # ten of 25, still working
    ([('Submitted', 10.0, 200.0), ('Cancelled', 10.0, 200.0)], [('e1', 901, 10.0, 200.0)], {'AAPL': 10.0}),
])
def test_control_a_row_the_tracker_vouches_for_settles_at_the_same_price(
        tmp_duckdb_path, observations, receipts, journaled):
    """The same order, the same price, and the tracker's word for the quantity: journaled - so what
    refuses above is the missing word and not the price, the lower bound or the tracker's rows."""
    row = _the_tracker_saw(*observations)
    assert row['fillQuantityKnown'] is True and row['avgFillPrice'] == 200.0
    reply = snapshot_reply(orders=[row], executions=[receipt_row(*receipt) for receipt in receipts])
    assert evidence_from_snapshot(reply, [901]).orders[0].fill_quantity_known is True
    gateway = _sleeve(tmp_duckdb_path, reply)
    assert reconcile_sleeve('s2p', gateway).inserted == len(receipts) and gateway.sleeve_holdings('s2p') == journaled


_what_a_flag_can_be = st.sampled_from([MISSING, False, None, True])
_what_a_quantity_can_be = st.one_of(st.sampled_from(UNREADABLE + [0.0, 7.0, 25.0, UNSET]),
                                    st.floats(min_value=0.0, max_value=1e6))
SNAPSHOT_FLAGS = {'account_confirmed': 'account_confirmed', 'execution_receipts_available': 'receipts_available',
                  'executions_complete': 'history_complete', 'orders_complete': 'orders_complete',
                  'complete': 'complete'}


def _with(mapping: dict, **said) -> dict:
    """``mapping`` with each key set to what is ``said`` of it - or without the key, for MISSING."""
    changed = dict(mapping)
    for key, value in said.items():
        if value is MISSING:
            changed.pop(key, None)
        else:
            changed[key] = value
    return changed


# "For ALL order rows" (the property below) was not true until the verifier of the follow-up: every row
# was `order_row`'s with five of its keys drawn, so no row carried an `avgFillPrice` other than 0.0, a
# `permId` other than 9010, an `orderType` other than MKT - and an adapter that reads the fill as known
# off a price passed. What a row and a snapshot say BESIDE the keys the evidence is made of is now
# drawn too. The row's other keys are read off a row the real tracker built, so that a key it starts
# writing is drawn from the day it does; the snapshot's off the reply the runtime's shape is kept in.
WHICH_ORDER = {'orderId', 'account', 'symbol', 'action', 'conId'}             # identity: not varied here
DRAWN_BY_NAME = {'status', 'brokerStatus', 'filled', 'totalQuantity', 'remaining', 'fillQuantityKnown',
                 'identityAmbiguous'}                                         # the property's own arguments
KEYS_BESIDE = sorted((set(_the_tracker_saw(('Filled', 25.0, 200.0))) | set(order_row(901, 'AAPL', 'BUY'))
                      | {'execution'}) - WHICH_ORDER - DRAWN_BY_NAME)
WHAT_THE_EVIDENCE_IS_MADE_OF = {'account', 'account_confirmed', 'execution_receipts_available',
                                'executions_complete', 'orders_complete', 'complete', 'observed_at',
                                'execution_replay', 'orders', 'executions'}
KEYS_ELSEWHERE = sorted(set(snapshot_reply()) - WHAT_THE_EVIDENCE_IS_MADE_OF)
NOTHING_ELSE: dict = {}
_ITS_OWN_EXECUTION = {'execId': 'e1', 'orderId': 901, 'shares': 10.0, 'cumQty': 10.0, 'price': 200.0,
                      'account': ACCOUNT, 'permId': 9010, 'time': '2026-09-29T14:31:05+00:00'}
_THE_ACCOUNTS_BOOK = [{'symbol': 'AAPL', 'position': 25.0, 'conId': 265598, 'account': ACCOUNT, 'avgCost': 200.0}]
_anything_else = st.one_of(
    st.sampled_from([MISSING, None, True, False, 0, 0.0, -1.0, 1, 7.0, 10.0, 25.0, 200.0, 9010, UNSET, NAN, INF, '',
                     'x', 'Filled', 'MKT', 'proposal', _ITS_OWN_EXECUTION, _THE_ACCOUNTS_BOOK, []]),
    st.floats(min_value=0.0, max_value=1e6))
# a price is always among them (it is the key the verifier's wrong adapter read), the rest half the time
_beside = st.fixed_dictionaries({'avgFillPrice': _anything_else},
                                optional={key: _anything_else for key in KEYS_BESIDE if key != 'avgFillPrice'})
_elsewhere = st.fixed_dictionaries({}, optional={key: _anything_else for key in KEYS_ELSEWHERE})
# every flag of the snapshot says yes in half the examples: only then is a row that does not vouch asked
# whether it settles anything (drawn independently, all five say yes once in a thousand)
_flags = st.one_of(st.just((True, True, True, True, True)), st.tuples(*[_what_a_flag_can_be] * 5))


def test_the_keys_drawn_beside_the_evidence_are_the_trackers_and_the_runtimes():
    """What `beside` and `elsewhere` range over, said once: at least these - whatever is added later."""
    assert {'avgFillPrice', 'permId', 'orderType', 'orderRef', 'brokerOrderRef', 'clientIntentId', 'clientId',
            'identity', 'observed_at', 'execution'} <= set(KEYS_BESIDE)
    assert not set(KEYS_BESIDE) & (WHICH_ORDER | DRAWN_BY_NAME)
    assert {'positions', 'positions_complete', 'journal_healthy', 'retry_safe', 'intent_outcome',
            'client_id'} <= set(KEYS_ELSEWHERE)
    assert not set(KEYS_ELSEWHERE) & (WHAT_THE_EVIDENCE_IS_MADE_OF | set(SNAPSHOT_FLAGS))


@settings(max_examples=400, deadline=None)
@example(status='Filled', broker_status='Filled', known=MISSING, ambiguous=MISSING, filled=None, total=25.0,
         remaining=0.0, receipts='none', flags=(True, True, True, True, True),              # the review's row
         beside=NOTHING_ELSE, elsewhere=NOTHING_ELSE)
@example(status='Filled', broker_status='Filled', known=False, ambiguous=False, filled=25.0, total=25.0,
         remaining=0.0, receipts='cover what the row says filled', flags=(True, True, True, True, True),
         beside=NOTHING_ELSE, elsewhere=NOTHING_ELSE)
@example(status='Cancelled', broker_status='Cancelled', known=MISSING, ambiguous=True, filled=0.0, total=25.0,
         remaining=0.0, receipts='none', flags=(True, True, True, True, MISSING),
         beside=NOTHING_ELSE, elsewhere=NOTHING_ELSE)
@example(status='Filled', broker_status='Filled', known=True, ambiguous=True, filled=25.0, total=25.0,
         remaining=0.0, receipts='cover the whole order', flags=(MISSING, True, True, True, True),
         beside=NOTHING_ELSE, elsewhere=NOTHING_ELSE)
@example(status='Submitted', broker_status='Filled', known=None, ambiguous=None, filled=25.0, total=25.0,
         remaining=0.0, receipts='cover the whole order', flags=(True, MISSING, False, MISSING, True),
         beside=NOTHING_ELSE, elsewhere=NOTHING_ELSE)
# the verifier's row - what the tracker restores from a checkpoint: a lower bound of ten, at a price
@example(status='Unknown', broker_status='Filled', known=False, ambiguous=MISSING, filled=10.0, total=25.0,
         remaining=None, receipts='cover what the row says filled', flags=(True, True, True, True, True),
         beside={'avgFillPrice': 200.0}, elsewhere=NOTHING_ELSE)
# ... a Filled that came with a price and no quantity: read as "0 filled, known" it is bought again whole
@example(status='Unknown', broker_status='Filled', known=False, ambiguous=MISSING, filled=0.0, total=25.0,
         remaining=None, receipts='none', flags=(True, True, True, True, True),
         beside={'avgFillPrice': 200.0}, elsewhere=NOTHING_ELSE)
# ... the row's own execution and the account's book both say 25 AAPL filled; the tracker does not
@example(status='Filled', broker_status='Filled', known=False, ambiguous=MISSING, filled=25.0, total=25.0,
         remaining=0.0, receipts='cover the whole order', flags=(True, True, True, True, True),
         beside={'avgFillPrice': 200.0, 'execution': dict(_ITS_OWN_EXECUTION, shares=25.0, cumQty=25.0)},
         elsewhere={'positions': _THE_ACCOUNTS_BOOK, 'positions_complete': True})
# ... an order with no permanent id and no price: "it never reached the broker" is not "0 filled, known"
@example(status='PendingSubmit', broker_status='PendingSubmit', known=MISSING, ambiguous=MISSING, filled=None,
         total=25.0, remaining=25.0, receipts='none', flags=(True, True, True, True, True),
         beside={'avgFillPrice': MISSING, 'permId': 0}, elsewhere=NOTHING_ELSE)
@given(status=st.sampled_from(ORDER_STATUSES), broker_status=st.sampled_from(ORDER_STATUSES),
       known=_what_a_flag_can_be, ambiguous=_what_a_flag_can_be, filled=_what_a_quantity_can_be,
       total=_what_a_quantity_can_be, remaining=_what_a_quantity_can_be,
       receipts=st.sampled_from(['none', 'cover what the row says filled', 'cover the whole order']),
       flags=_flags, beside=_beside, elsewhere=_elsewhere)
def test_every_flag_of_the_evidence_is_its_own_key_of_the_snapshot_and_nothing_else(
        status, broker_status, known, ambiguous, filled, total, remaining, receipts, flags, beside, elsewhere):
    """For ALL order rows and snapshots: a flag of the evidence is True exactly when the snapshot says
    True under that flag's own key - not when the status is terminal, not when the numbers add up, not
    when the receipts cover the fill, not when the other flags or the overall verdict say so - and not
    when anything ELSE in the row or the snapshot says so: a price, a permanent id, the row's own
    execution, the account's book. The evidence read off a row and a snapshot is the evidence read off
    them with everything beside the keys it is made of taken away."""
    plain = _with(order_row(901, 'AAPL', 'BUY', status, filled=filled, totalQuantity=total),
                  fillQuantityKnown=known, identityAmbiguous=ambiguous)
    row = _with(plain, remaining=remaining, brokerStatus=broker_status, **beside)
    covered = {'none': None, 'cover what the row says filled': filled, 'cover the whole order': 25.0}[receipts]
    executions = [] if covered is None else [receipt_row('e1', 901, covered, 200.0)]
    said = dict(zip(SNAPSHOT_FLAGS, flags))
    reply = _with(snapshot_reply(orders=[row], executions=executions), **said, **elsewhere)
    evidence = evidence_from_snapshot(reply, [901])
    # compared as written out, so that a number which is not one (should the adapter ever hand a NaN on,
    # as a repair of WP16-F2 may) is the same on both sides
    without = evidence_from_snapshot(_with(snapshot_reply(orders=[plain], executions=executions), **said), [901])
    assert repr(evidence) == repr(without), 'something beside the keys the evidence is made of was read'
    (observation,) = evidence.orders
    assert observation.fill_quantity_known is (known is True)
    assert observation.identity_ambiguous is (ambiguous is True)
    for (key, attribute), said in zip(SNAPSHOT_FLAGS.items(), flags):
        assert getattr(evidence, attribute) is (said is True), key
    # ... and a row nobody vouches for never settles its order, whatever the rest of it says
    if known is not True and all(said is True for said in flags):
        gateway = FakeGateway(proposals=[executed(1, 'AAPL', 'BUY', 25)], positions={'AAPL': 25.0}, evidence=evidence)
        with pytest.raises(Refusal) as refusal:
            reconcile_sleeve('s2p', gateway)
        assert refusal.value.code == 'EXECUTIONS_INCOMPLETE' and gateway.recorded == []


@pytest.mark.parametrize('said', [MISSING, False, None], ids=['the key is absent', 'False', 'None'])
@pytest.mark.parametrize('key', list(SNAPSHOT_FLAGS))
def test_one_flag_the_snapshot_does_not_give_refuses_whatever_the_other_flags_and_the_rows_say(
        tmp_duckdb_path, key, said):
    """The order is Filled, vouched for, and its receipt is there; four of the five flags say yes. The
    fifth - absent, as from an older server, or False - is not made up from the other four, from the
    account being named, or from the journal being healthy: reconcile refuses and journals nothing."""
    reply = _with(snapshot_reply(orders=[order_row(901, 'AAPL', 'BUY', 'Filled', filled=25.0)],
                                 executions=[receipt_row('e1', 901, 25.0, 200.0)]), **{key: said})
    assert all(reply.get(other) is True for other in SNAPSHOT_FLAGS if other != key)
    assert reply['account'] == ACCOUNT and reply['journal_healthy'] is True and reply['positions_complete'] is True
    evidence = evidence_from_snapshot(reply, [901])
    assert {attribute: getattr(evidence, attribute) for attribute in SNAPSHOT_FLAGS.values()} == {
        attribute: other != key for other, attribute in SNAPSHOT_FLAGS.items()}
    gateway = _sleeve(tmp_duckdb_path, reply)
    with pytest.raises(Refusal) as refusal:
        reconcile_sleeve('s2p', gateway)
    assert refusal.value.code == ('EXECUTIONS_INCOMPLETE' if key == 'complete' else 'EXECUTIONS_UNREADABLE')
    assert gateway.sleeve_holdings('s2p') == {}


def test_rows_that_are_not_rows_are_dropped_and_the_order_is_then_unknown(tmp_duckdb_path):
    reply = snapshot_reply(orders=[None, 'order 901', 901, ['orderId', 901]],
                           executions=[None, 'e1', 25.0, ('execId', 'e1')], complete=False)
    evidence = evidence_from_snapshot(reply, [901])
    assert evidence.orders == () and evidence.executions == ()
    gateway = _sleeve(tmp_duckdb_path, reply)
    with pytest.raises(Refusal) as refusal:
        reconcile_sleeve('s2p', gateway)
    assert refusal.value.code == 'EXECUTIONS_INCOMPLETE' and 'unknown to the broker tracker' in refusal.value.message


def test_evidence_of_another_account_or_another_order_is_not_this_sleeves(tmp_duckdb_path):
    """A second account and a second instrument in the same snapshot."""
    reply = snapshot_reply(
        orders=[order_row(901, 'AAPL', 'BUY', 'Filled', filled=25.0),
                order_row(901, 'AAPL', 'BUY', 'Filled', filled=99.0, account='U7654321'),
                order_row(905, 'MSFT', 'SELL', 'Filled', filled=7.0)],
        executions=[receipt_row('e1', 901, 25.0, 200.0),
                    receipt_row('e2', 901, 99.0, 201.0, account='U7654321'),
                    receipt_row('e3', 905, 7.0, 400.0)])
    evidence = evidence_from_snapshot(reply, [901])
    assert [(o.order_id, o.filled) for o in evidence.orders] == [(901, 25.0)]
    assert [(e.exec_id, e.account, e.perm_id) for e in evidence.executions] == [('e1', ACCOUNT, 9010)]
    report = reconcile_sleeve('s2p', _sleeve(tmp_duckdb_path, reply))
    assert report.matched_by_symbol == {'AAPL': 25.0}


def test_an_order_id_that_is_not_a_number_makes_the_evidence_unreadable_not_empty(tmp_duckdb_path):
    reply = snapshot_reply(orders=[order_row('nine-oh-one', 'AAPL', 'BUY', 'Filled', filled=25.0)])
    with pytest.raises(ValueError):
        evidence_from_snapshot(reply, [901])
    with pytest.raises(Refusal) as refusal:
        reconcile_sleeve('s2p', _sleeve(tmp_duckdb_path, reply))
    assert refusal.value.code == 'EXECUTIONS_UNREADABLE'


@pytest.mark.parametrize('reply', [None, [], 'snapshot', 7])
def test_a_reply_that_is_not_a_snapshot_is_a_failed_read(reply):
    mmr = FakeMMR([], pd.DataFrame(), {})
    mmr._exec_snapshot = reply
    with pytest.raises(ConnectionError, match='not a snapshot'):
        SdkGateway(mmr).execution_evidence([901])


def test_the_execution_replay_scope_is_copied_only_from_a_mapping():
    assert evidence_from_snapshot(snapshot_reply(), [901]).replay_scope == 'broker_available_recent_history'
    assert evidence_from_snapshot(snapshot_reply(execution_replay=None), [901]).replay_scope == ''
    assert evidence_from_snapshot(snapshot_reply(execution_replay='everything'), [901]).replay_scope == ''
    assert evidence_from_snapshot(snapshot_reply(execution_replay={'scope': None}), [901]).replay_scope == ''
    assert evidence_from_snapshot(snapshot_reply(observed_at=None, account=None), [901]).observed_at == ''
    assert evidence_from_snapshot(snapshot_reply(observed_at=None, account=None), [901]).account == ''


# ---------------------------------------------------------------------------
# The execution time a journal row is dated by
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('value, expected', [
    ('2026-09-29T14:31:05+00:00', dt.datetime(2026, 9, 29, 14, 31, 5, tzinfo=UTC)),
    ('2026-09-29T14:31:05Z', dt.datetime(2026, 9, 29, 14, 31, 5, tzinfo=UTC)),
    ('2026-09-29T10:31:05-04:00', dt.datetime(2026, 9, 29, 14, 31, 5, tzinfo=UTC)),
    ('2026-09-29T14:31:05', dt.datetime(2026, 9, 29, 14, 31, 5, tzinfo=UTC)),              # naive = UTC
    (dt.datetime(2026, 9, 29, 14, 31, 5), dt.datetime(2026, 9, 29, 14, 31, 5, tzinfo=UTC)),
    (dt.datetime(2026, 9, 29, 14, 31, 5, tzinfo=UTC), dt.datetime(2026, 9, 29, 14, 31, 5, tzinfo=UTC)),
    ('yesterday', None), ('', None), ('Z', None), (None, None), (1759156265, None), (20260929.0, None),
])
def test_a_receipt_time_is_an_aware_instant_or_nothing(value, expected):
    evidence = evidence_from_snapshot(snapshot_reply(executions=[receipt_row('e1', 901, 25.0, 200.0, time=value)]),
                                      [901])
    when = evidence.executions[0].time
    assert when == expected
    if when is not None:
        assert when.tzinfo is not None and when.utcoffset() is not None


def test_a_receipt_dated_by_a_new_york_offset_is_journaled_on_its_own_trade_date(tmp_duckdb_path):
    """15:59:30 New York on the 28th, written with its own offset: the 28th, not the UTC date of arrival."""
    reply = snapshot_reply(orders=[order_row(901, 'AAPL', 'BUY', 'Filled', filled=25.0)],
                           executions=[receipt_row('e1', 901, 25.0, 199.5, time='2026-09-28T15:59:30-04:00')])
    report = reconcile_sleeve('s2p', _sleeve(tmp_duckdb_path, reply))
    assert [(f.exec_id, f.trade_date) for f in report.matched] == [('e1', dt.date(2026, 9, 28))]


@pytest.mark.parametrize('value', ['yesterday', '', None, 1759156265])
def test_a_receipt_without_a_readable_time_journals_nothing(tmp_duckdb_path, value):
    reply = snapshot_reply(orders=[order_row(901, 'AAPL', 'BUY', 'Filled', filled=25.0)],
                           executions=[receipt_row('e1', 901, 25.0, 200.0, time=value)])
    gateway = _sleeve(tmp_duckdb_path, reply)
    with pytest.raises(Refusal) as refusal:
        reconcile_sleeve('s2p', gateway)
    assert refusal.value.code == 'EXECUTIONS_INCOMPLETE' and 'no execution time' in refusal.value.message
    assert gateway.sleeve_holdings('s2p') == {}


# ---------------------------------------------------------------------------
# The rest of what crosses the adapter, field for field
# ---------------------------------------------------------------------------

def test_a_stored_proposal_reaches_the_planner_field_for_field():
    """A proposal of ANOTHER group comes first in the store, a sleeve proposal with every field set second,
    and one with nothing optional set last: the sleeve's two arrive, complete, in store order."""
    created = dt.datetime(2026, 9, 1, 10, 0)
    rows = [_row(8, 'TSLA', 'BUY', 9, 'EXECUTED', group='manual_ideas', order_ids=[908]),
            TradeProposal(id=7, symbol='msft', action='sell', quantity=7.5, status='EXECUTED',
                          source='rebalance:s2p:2026-08-31', group='sleeve_s2p', created_at=created,
                          metadata={'submission_quantity': 7.5, 'con_id': 272093}, order_ids=['907', 917]),
            TradeProposal(id=None, symbol='NVDA', action='BUY', quantity=None, status='PENDING', source=None,
                          group='sleeve_s2p', created_at=None, metadata=None, order_ids=None),
            TradeProposal(id=9, symbol='AMD', action='BUY', quantity=1, status='PENDING', group=None)]
    mmr = FakeMMR(rows, pd.DataFrame(), {})
    records = SdkGateway(mmr).proposals_in_group('sleeve_s2p')
    assert records == [
        ProposalRecord(id=7, symbol='MSFT', action='SELL', quantity=7.5, status='EXECUTED',
                       source='rebalance:s2p:2026-08-31', group='sleeve_s2p', created_at=created,
                       metadata={'submission_quantity': 7.5, 'con_id': 272093}, order_ids=(907, 917)),
        ProposalRecord(id=0, symbol='NVDA', action='BUY', quantity=None, status='PENDING', source='',
                       group='sleeve_s2p', created_at=None, metadata={}, order_ids=()),
    ]
    assert mmr.store.calls == [('query', None, 1_000_000)]              # every status, not the SDK's 50 newest


def test_a_sleeve_whose_name_begins_with_another_sleeves_name_keeps_its_own_proposals():
    """``sleeve_s2p`` and ``sleeve_s2p_live`` are two sleeves: a group is compared whole. Matched by its
    beginning, the longer sleeve's proposals - and with them its broker order ids, the journal's only
    evidence of what a sleeve bought - would be the shorter sleeve's as well."""
    rows = [_row(1, 'AAPL', 'BUY', 25, 'EXECUTED', group='sleeve_s2p', order_ids=[901]),
            _row(2, 'MSFT', 'BUY', 7, 'EXECUTED', group='sleeve_s2p_live', order_ids=[902]),
            _row(3, 'NVDA', 'BUY', 4, 'PENDING', group='sleeve_s2'),
            _row(4, 'TSLA', 'BUY', 9, 'PENDING', group='SLEEVE_S2P')]
    gateway = SdkGateway(FakeMMR(rows, pd.DataFrame(), {}))
    assert [(r.id, tuple(r.order_ids)) for r in gateway.proposals_in_group('sleeve_s2p')] == [(1, (901,))]
    assert [(r.id, tuple(r.order_ids)) for r in gateway.proposals_in_group('sleeve_s2p_live')] == [(2, (902,))]
    assert [r.id for r in gateway.proposals_in_group('sleeve_s2')] == [3]
    assert gateway.proposals_in_group('sleeve') == [] and gateway.proposals_in_group('') == []


def test_asking_about_no_orders_is_answered_without_the_broker_as_complete_evidence_of_nothing():
    mmr = FakeMMR([], pd.DataFrame(), {})
    assert SdkGateway(mmr).execution_evidence([]) == ExecutionEvidence(
        account='', account_confirmed=True, receipts_available=True, history_complete=True, orders_complete=True,
        observed_at='', orders=(), executions=(), complete=True, replay_scope='nothing requested')
    assert mmr.calls == []


def test_the_failed_read_names_what_came_back():
    mmr = FakeMMR([], pd.DataFrame(), {})
    mmr._exec_snapshot = ['not', 'a', 'snapshot']
    with pytest.raises(ConnectionError) as failure:
        SdkGateway(mmr).execution_evidence([901])
    assert str(failure.value) == 'execution_snapshot returned list, not a snapshot'


def test_an_order_observation_is_copied_field_for_field_and_what_the_broker_left_out_is_left_blank():
    full = order_row(901, 'aapl', 'buy', 'Submitted', filled=20.0, totalQuantity=25.0, conId=265598,
                     identityAmbiguous=True)
    bare = {'orderId': 902, 'fillQuantityKnown': True, 'filled': 7.0}       # no symbol, side, status, conId, account
    evidence = evidence_from_snapshot(snapshot_reply(orders=['garbage', full, bare]), [901, 902])
    assert list(evidence.orders) == [
        OrderObservation(order_id=901, symbol='AAPL', action='BUY', status='Submitted', filled=20.0,
                         fill_quantity_known=True, con_id=265598, identity_ambiguous=True, total_quantity=25.0),
        OrderObservation(order_id=902, symbol='', action='', status='', filled=7.0, fill_quantity_known=True,
                         con_id=0, identity_ambiguous=False, total_quantity=0.0),
    ]


def test_an_observation_that_does_not_name_its_instrument_or_side_is_matched_on_the_proposals(tmp_duckdb_path):
    """ports.OrderObservation.action: "'' when the broker never said". Blank is not a contradiction."""
    reply = snapshot_reply(orders=[{'orderId': 901, 'status': 'Filled', 'filled': 25.0, 'fillQuantityKnown': True}],
                           executions=[receipt_row('e1', 901, 25.0, 200.0)])
    report = reconcile_sleeve('s2p', _sleeve(tmp_duckdb_path, reply))
    assert report.inserted == 1 and report.matched_by_symbol == {'AAPL': 25.0}


def _bought_then_sold(duckdb_path, reply) -> SdkGateway:
    """The sleeve bought 25 AAPL (proposal 1, order 901 - journaled) and then sold them (proposal 2, order
    902). The account also holds 30 AAPL that are somebody else's."""
    rows = [_row(1, 'AAPL', 'BUY', 25, 'EXECUTED', meta={'submission_quantity': 25.0}, order_ids=[901]),
            _row(2, 'AAPL', 'SELL', 25, 'EXECUTED', source='rebalance:s2p:2026-09-28',
                 meta={'submission_quantity': 25.0}, order_ids=[902])]
    gateway = _gateway(duckdb_path, snapshots={'AAPL': {'last': 200.0}, 'MSFT': {'last': 400.0}},
                       positions=[('AAPL', 'STK', 30.0)], rows=rows, exec_snapshot=reply)
    gateway.record_fills([_journal_row('b1', 'AAPL', 25.0)])
    return gateway


_BOUGHT = order_row(901, 'AAPL', 'BUY', 'Filled', filled=25.0)
_BOTH_RECEIPTS = [receipt_row('b1', 901, 25.0, 200.0), receipt_row('s1', 902, 25.0, 201.0)]


@pytest.mark.parametrize('reply', [
    snapshot_reply(orders=[_BOUGHT, {'orderId': 902, 'status': 'Filled', 'filled': 25.0, 'fillQuantityKnown': True}],
                   executions=_BOTH_RECEIPTS),
    snapshot_reply(orders=[_BOUGHT], executions=_BOTH_RECEIPTS, complete=False),
], ids=['the broker names no side for the sale', 'the order tracker never observed the sale'])
def test_a_sale_the_broker_does_not_name_is_journaled_as_a_sale(tmp_duckdb_path, reply):
    """The two ways the evidence can leave the side of an order unsaid: an observation without an action
    (ports.OrderObservation: "'' when the broker never said") and no observation at all, the order then
    being settled by receipts that cover everything it submitted. On both the side is the PROPOSAL's.
    The examples of these two paths were both purchases until the second review, so a row signed BUY
    whenever the broker was silent passed: the sleeve that sold its 25 AAPL held 50, and with 30 of
    somebody else's in the account its next plan sold 30 shares that were not its own."""
    gateway = _bought_then_sold(tmp_duckdb_path, reply)
    report = reconcile_sleeve('s2p', gateway)
    assert report.inserted == 1
    assert [(f.exec_id, f.ticker, f.quantity) for f in report.matched] == [('b1', 'AAPL', 25.0), ('s1', 'AAPL', -25.0)]
    assert report.holdings.get('AAPL', 0.0) == 0.0 and gateway.sleeve_holdings('s2p').get('AAPL', 0.0) == 0.0
    plan = make_plan(validate_targets(make_doc(weights={'MSFT': 0.3})), gateway, today=TODAY)
    assert plan.holdings == {} and plan.sells == []


def test_a_receipt_is_copied_field_for_field_and_what_the_broker_left_out_is_left_blank():
    full = receipt_row('e2', 901, 5.0, 0.5, cum_qty=25.0, time='2026-09-29T14:31:05+00:00')    # a sub-dollar price
    bare = {'execId': 'e1', 'orderId': 901, 'shares': 20.0, 'cumQty': 20.0}
    reply = snapshot_reply(executions=['garbage',                                        # not a row at all
                                       {'execId': '', 'orderId': 901, 'shares': 1.0},   # no execId: not a receipt
                                       receipt_row('e9', 777, 1.0, 1.0),                 # not asked about
                                       receipt_row('e8', 901, 9.0, 1.0, account='U7654321'),   # another account
                                       full, bare])
    evidence = evidence_from_snapshot(reply, [901])
    assert list(evidence.executions) == [
        Execution(exec_id='e1', order_id=901, shares=20.0, cum_qty=20.0, price=None, time=None, account='',
                  perm_id=0),
        Execution(exec_id='e2', order_id=901, shares=5.0, cum_qty=25.0, price=0.5,
                  time=dt.datetime(2026, 9, 29, 14, 31, 5, tzinfo=UTC), account=ACCOUNT, perm_id=9010),
    ]


def test_a_row_without_an_order_id_belongs_to_no_order_not_to_order_one():
    reply = snapshot_reply(orders=[{'status': 'Filled', 'filled': 25.0, 'fillQuantityKnown': True, 'symbol': 'AAPL'},
                                   {'orderId': None, 'status': 'Filled', 'filled': 25.0, 'fillQuantityKnown': True}],
                           executions=[{'execId': 'e1', 'shares': 25.0, 'cumQty': 25.0},
                                       {'execId': 'e2', 'orderId': 0, 'shares': 25.0, 'cumQty': 25.0}])
    evidence = evidence_from_snapshot(reply, [1, 2])
    assert evidence.orders == () and evidence.executions == ()


def test_a_position_line_that_does_not_say_what_it_is_counts_as_a_stock():
    frame = pd.DataFrame([{'symbol': 'AAPL', 'position': 25.0}, {'symbol': 'MSFT', 'position': 7.0}])
    assert SdkGateway(FakeMMR([], frame, {})).stock_positions() == {'AAPL': 25.0, 'MSFT': 7.0}


def test_net_liquidation_of_one_dollar_is_still_a_readable_number():
    assert SdkGateway(FakeMMR([], pd.DataFrame(), {}, net_liq=(True, 1.0))).account_net_liquidation() == 1.0
    assert SdkGateway(FakeMMR([], pd.DataFrame(), {}, net_liq=(True, -1.0))).account_net_liquidation() is None
    assert SdkGateway(FakeMMR([], pd.DataFrame(), {}, net_liq=(True, INF))).account_net_liquidation() is None


def test_a_batch_of_prices_that_fails_says_which_names_and_why(monkeypatch):
    """sdk_gateway.price_many: "A batch that fails prices none of its names (None, with the reason logged)"."""
    import logging

    import trader.common.logging_helper as logging_helper
    import trader.rebalance.sdk_gateway as gateway_module

    class Collect(logging.Handler):
        def __init__(self):
            super().__init__()
            self.said: list = []

        def emit(self, record):
            self.said.append((record.levelname, record.getMessage()))

    # The adapter asks logging_helper.setup_logging for its logger at the moment a batch fails. The
    # real one configures the process's logging from ~/.config/mmr/logging.yaml; here it is asked for
    # the logger by name and handed one this test built, so nothing of the operator's is read.
    logger, listener, asked = logging.Logger('a-logger-this-test-built', logging.WARNING), Collect(), []
    logger.addHandler(listener)
    monkeypatch.setattr(logging_helper, 'setup_logging', lambda *args, **kwargs: asked.append((args, kwargs)) or logger)
    monkeypatch.setattr(gateway_module, 'PRICE_BATCH', 3)
    mmr = FakeMMR([], pd.DataFrame(), {name: {'last': 10.0} for name in ('A', 'B', 'C', 'D', 'E', 'F', 'G')})
    mmr.batch_failure = lambda symbols: 'D' in symbols
    prices = SdkGateway(mmr).price_many(['A', 'B', 'C', 'D', 'E', 'F', 'G'])
    assert prices == {'A': 10.0, 'B': 10.0, 'C': 10.0, 'D': None, 'E': None, 'F': None, 'G': 10.0}
    assert asked == [((), {'module_name': 'rebalance'})]
    assert listener.said == [('WARNING', 'rebalance: pricing 3 names (D..F) failed: get_snapshots_batch timed out')]


# ---------------------------------------------------------------------------
# The production constructor and the journal's location
# ---------------------------------------------------------------------------

class _RecordingMMR:
    """Stands in for trader.sdk.MMR in SdkGateway.connect(): records what it is built with and what is
    called on it, and refuses everything the constructor has no business touching."""

    instances: list = []

    def __init__(self, *args, **kwargs):
        self.built_with = (args, kwargs)
        self.calls: list = []
        type(self).instances.append(self)

    def connect(self, *args, **kwargs):
        self.calls.append(('connect', args, kwargs))
        return self

    def close(self):
        self.calls.append(('close', (), {}))

    def __getattr__(self, name):
        raise AssertionError(f'SdkGateway.connect() touched MMR.{name}')


@pytest.fixture
def recording_mmr(monkeypatch):
    import trader.sdk
    _RecordingMMR.instances = []
    monkeypatch.setattr(trader.sdk, 'MMR', _RecordingMMR)
    return _RecordingMMR


def test_connect_builds_one_sdk_connects_it_and_does_nothing_else(recording_mmr):
    gateway = SdkGateway.connect(config_file='/etc/mmr/paper.yaml', timeout=7)
    (mmr,) = recording_mmr.instances
    assert mmr.built_with == ((), {'config_file': '/etc/mmr/paper.yaml', 'timeout': 7})
    assert mmr.calls == [('connect', (), {})]
    assert isinstance(gateway, SdkGateway) and gateway._mmr is mmr
    gateway.close()
    gateway.close()                                     # closing twice disconnects once
    assert mmr.calls == [('connect', (), {}), ('close', (), {})]


def test_connect_defaults_to_the_default_config_and_a_thirty_second_timeout(recording_mmr):
    SdkGateway.connect()
    (mmr,) = recording_mmr.instances
    assert mmr.built_with == ((), {'config_file': '', 'timeout': 30})


def test_the_cli_builds_its_gateway_with_the_config_it_was_given(recording_mmr):
    from trader.rebalance.__main__ import _default_gateway
    gateway = _default_gateway('/etc/mmr/live.yaml')
    (mmr,) = recording_mmr.instances
    assert mmr.built_with == ((), {'config_file': '/etc/mmr/live.yaml', 'timeout': 30})
    assert mmr.calls == [('connect', (), {})] and isinstance(gateway, SdkGateway)


@pytest.mark.parametrize('config', [{}, {'duckdb_path': ''}, {'duckdb_path': None}])
def test_a_journal_with_no_configured_database_is_an_error_not_a_default_file(config):
    mmr = FakeMMR([], pd.DataFrame(), {})
    mmr._container = SimpleNamespace(config=lambda: config)
    gateway = SdkGateway(mmr)
    with pytest.raises(ValueError) as failure:
        gateway.sleeve_holdings('s2p')
    assert str(failure.value) == 'duckdb_path not configured'
    with pytest.raises(ValueError, match='duckdb_path not configured'):
        gateway.record_fills([_journal_row('e1', 'AAPL', 25.0)])


def test_an_unreadable_journal_location_refuses_the_plan():
    mmr = FakeMMR([], pd.DataFrame(), {'AAPL': {'last': 200.0}})
    mmr._container = SimpleNamespace(config=lambda: {})
    with pytest.raises(Refusal) as refusal:
        make_plan(validate_targets(make_doc(weights={'AAPL': 0.5})), SdkGateway(mmr), today=TODAY)
    assert refusal.value.code == 'JOURNAL_UNREADABLE' and 'duckdb_path not configured' in refusal.value.message
