"""One owner name: what the audit trail stamps is what the gate counts (BUG-26).

The order-rate limit and the per-strategy turnover cap count ``ORDER_SUBMITTED``
rows per OWNER. Three pieces of code name that owner: the audit writer, which
stamps each row, and the two gate call sites (one per order path), which name
the bucket to count. Until ``order_reference.order_owner`` each spelled the
rule for itself, and they did not agree:

    writer            the order reference before '|mmr:', stripped, blank -> 'manual'
    direct path       the order reference, stripped, blank -> 'manual'
    expressive path   the caller's label, VERBATIM

so on ``place_expressive_order`` (approve, the AutoExecutor, any RPC peer) an
order labelled ``''``, ``'   '`` or ``' strat '`` was stamped ``manual`` /
``strat`` and counted under ``''`` / ``'   '`` / ``' strat '`` - a name no row
carries. Measured: with ``max_signals_per_hour = 2`` four opens under each of
those labels were all accepted, and a per-strategy turnover cap charged the
owner nothing.

What is stated here, through the real stack (RPC handler, Trader, executioner,
gate, chokepoint writer; only the broker is fake):

  * for every label - exact, blank, padded with spaces, tabs or a newline -
    and on BOTH order paths, with and without a durable intent: after N opens
    the next is refused for the order rate with the count N, exactly N reach
    the broker, and exactly N rows are stamped ``order_owner(label)``;
  * labels that name one owner share one budget;
  * the per-strategy turnover cap is charged to that same owner;
  * an EXIT under such a label still goes out when the budget is spent - the
    state the fix newly refuses opens in - and what "an exit" means there (an
    order whose position cannot be read, or is not yet listed when the server
    classifies the order, is an open, under every spelling);
  * the rule itself (``order_owner``), as a table and as properties;
  * that the writer and both gate sites call it, read from the source.

Two more things the one rule changed, on BOTH paths, found by the review of
the repair (2026-12-13) and stated here because the repair's own record said
the direct path was untouched:

  * a label that carries the delimiter itself and that the reservation
    accepts - ``'strat|mmr:<the id of the intent it is sent under>'`` - is
    stamped ``strat``. Both gate sites used to ask for it whole, a name no row
    carries, so it was never rate-limited on EITHER path; it is counted under
    ``strat`` on both now;
  * a label that is not text. The direct path's own spelling of the rule
    raised on one (``.strip()``), which refused the order before anything was
    reserved. ``order_owner`` does not raise, so that refusal is now explicit
    in ``TradeExecutioner.place_order`` - without it the order went on to the
    reservation, failed there, and left a reservation that DEFERRED a later
    exit on the same instrument.

HARM: an owner places more opening orders in an hour, or more opening notional
in a day, than the limit it was given, because of how its label is spelled.

Repaired since (fix unit D87, owner decision 27: "count an over-long label as
it is stamped"; the test near the end of the file was a strict xfail until
then): a label longer than the broker reference can carry is CUT when the
reference is built, after the gate has counted - its rows were stamped with
the cut name and counted under the whole one, on both paths. Both gate sites
now ask ``order_reference.stamped_owner``, which cuts as the reservation will
(tests/test_owner_label_cut_as_stamped.py). NOT fixed: a caller that changes
its label per order still has one bucket per label.

Found on the way, in no register, and repaired since (fix unit D35, owner
decision 4; the test at the end of the file, a strict xfail until then): on
the expressive path - and for a blank label that is not text on either path -
an order under a label that is not text failed only AFTER its reservation was
journaled. It is refused before anything is written now.
"""

from __future__ import annotations

import ast
import asyncio
import datetime as dt
import pathlib
import tempfile

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st
from ib_async import Forex, Position

import staged_broker
from gate_harness import (PATHS, GateClock, audit, gate_trader, opening_submissions, place, placed,
                          shut_down, submissions)
from staged_broker import staged_stack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.order_reference import order_owner, split_order_reference
from trader.trading.risk_gate import RiskLimits

REPO = pathlib.Path(__file__).resolve().parent.parent
NOON = dt.datetime(2026, 3, 4, 12, 0, 0)

# Owner names as strategies and operators carry them - and '' for "no name".
OWNERS = ['orb_googl', 'momentum-12_1', 'vwap.reclaim', 'A', 'ORB_Googl', 'manual', 'proposal',
          'global', 'two words', '']
# What a label can be padded with on either side.
PADS = ['', ' ', '   ', '\t', ' \t ', '\n']


@pytest.fixture(autouse=True)
def _every_test_runs_at_noon(monkeypatch):
    """The gate and the audit writer read this clock: an hour or a day that
    ended while a test was running must not be an outcome."""
    return GateClock(NOON).install(monkeypatch)


async def _opens(trader, path, label, count):
    return [await place(trader, path, audit(), 'BUY', 1, limit=10.0, algo_name=label)
            for _ in range(count)]


def _accepted(outcomes):
    return [outcome.is_success() for outcome in outcomes]


# --------------------------------------------------------------------------
# The rule
# --------------------------------------------------------------------------

OWNER_TABLE = [
    ('orb_googl', 'orb_googl'),
    ('ORB_Googl', 'ORB_Googl'),                   # case is part of the name
    ('two words', 'two words'),                   # and so is whitespace inside it
    ('', 'manual'), (None, 'manual'),             # no name
    ('   ', 'manual'), ('\t', 'manual'), ('\n \t', 'manual'),
    (' strat ', 'strat'), ('\tstrat\t', 'strat'), ('strat\n', 'strat'),
    ('manual', 'manual'), ('proposal', 'proposal'), ('global', 'global'),
    # the references a durable intent builds: owner + '|mmr:' + intent id
    ('strat|mmr:simple:0123abcd', 'strat'),
    (' strat |mmr:expressive:0123abcd', 'strat'),
    ('|mmr:expressive:0123abcd', 'manual'),
    ('   |mmr:simple:0123abcd', 'manual'),
    ('a|mmr:b|mmr:c', 'a'),                       # cut at the FIRST delimiter
    ('a|mmr', 'a|mmr'),                           # not the delimiter
    (0, 'manual'), (False, 'manual'),             # nothing, whatever its type
    (7, '7'),                                     # never an exception: the writer runs for exits too
]


@pytest.mark.parametrize(('reference', 'owner'), OWNER_TABLE, ids=[repr(row[0]) for row in OWNER_TABLE])
def test_the_owner_of_an_order_reference(reference, owner):
    assert order_owner(reference) == owner


@settings(max_examples=300, deadline=None)
@given(reference=st.one_of(st.text(max_size=40), st.text(alphabet=' \t\n|mr:ab', max_size=30)))
def test_an_owner_is_a_name_with_no_padding_no_delimiter_and_never_empty(reference):
    owner = order_owner(reference)
    assert owner and owner == owner.strip() and '|mmr:' not in owner
    # and naming an owner by its own name names the same owner
    assert order_owner(owner) == owner


_NO_DELIMITER = st.text(alphabet=st.characters(exclude_characters='|'), max_size=30)


@settings(max_examples=300, deadline=None)
@given(label=_NO_DELIMITER, intent=_NO_DELIMITER.filter(bool))
def test_the_reference_a_durable_intent_builds_has_the_owner_of_its_label(label, intent):
    """``Trader.reserve_broker_order`` appends ``|mmr:<intent id>`` to a label
    that carries no delimiter. The row written after that is stamped with the
    owner the gate counted before it, and ``split_order_reference`` - which
    cuts at the LAST delimiter - cuts such a reference at the same place."""
    reference = f'{label}|mmr:{intent}'
    assert order_owner(reference) == order_owner(label)
    assert split_order_reference(reference) == (label, intent)
    assert order_owner(reference) == (split_order_reference(reference)[0].strip() or 'manual')


# --------------------------------------------------------------------------
# Both paths: the gate counts the rows stamped with the order's owner
# --------------------------------------------------------------------------

@settings(max_examples=30, deadline=None, suppress_health_check=list(HealthCheck))
@example(path='expressive', owner='', left='', right='', limit=2, durable=False)        # the register's
@example(path='expressive', owner='', left='   ', right='', limit=2, durable=False)     # three labels:
@example(path='expressive', owner='strat', left=' ', right=' ', limit=2, durable=False)  # '', '   ', ' strat '
@example(path='expressive', owner='strat', left='\t', right='\t', limit=2, durable=True)
@example(path='expressive', owner='', left='\n', right='\t', limit=1, durable=True)
@example(path='direct', owner='strat', left='\t', right=' ', limit=2, durable=True)
@example(path='direct', owner='', left='', right='', limit=3, durable=False)
@given(path=st.sampled_from(PATHS), owner=st.sampled_from(OWNERS), left=st.sampled_from(PADS),
       right=st.sampled_from(PADS), limit=st.integers(1, 3), durable=st.booleans())
def test_the_gate_counts_exactly_the_rows_stamped_with_the_orders_owner(
        monkeypatch, path, owner, left, right, limit, durable):
    """For ALL labels, limits N and both paths: N opens are accepted, the next
    two are refused for the order rate - with the count N, which is the number
    of rows the gate found - exactly N reach the broker, and the audit trail
    holds exactly N opening rows, each stamped ``order_owner(label)``.

    ``durable``: the branch production takes, where the order's reference
    gains ``|mmr:<intent id>`` before the row is written."""
    GateClock(NOON).install(monkeypatch)
    label = f'{left}{owner}{right}'
    with tempfile.TemporaryDirectory(prefix='mmr-owner-bucket-') as directory:
        trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=limit),
                                durable_dir=pathlib.Path(directory) if durable else None)
        try:
            outcomes = asyncio.run(_opens(trader, path, label, limit + 2))
        finally:
            shut_down(trader)
        assert _accepted(outcomes) == [True] * limit + [False, False], (label, [o.error for o in outcomes])
        for refused in outcomes[limit:]:
            assert f'order rate limit exceeded: {limit} >= {limit}/hour' in refused.error
        assert len(placed(trader)) == limit
        rows = opening_submissions(trader.event_store.events)
        assert [row.strategy_name for row in rows] == [order_owner(label)] * limit
        if durable:
            assert all(order_owner(trade.order.orderRef) == order_owner(label) for trade in trader.placed)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('labels', [
    (' strat ', 'strat', '\tstrat', 'strat\n'),
    ('', 'manual', '   ', '\tmanual '),
], ids=['padded-and-bare', 'blank-and-manual'])
async def test_labels_that_name_one_owner_share_one_hourly_budget(path, labels):
    """Limit 2, four opens under four spellings of one owner: two at most.
    Counted verbatim, each spelling was a bucket of its own."""
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    outcomes = [await place(trader, path, audit(), 'BUY', 1, limit=10.0, algo_name=label)
                for label in labels]
    shut_down(trader)
    assert _accepted(outcomes) == [True, True, False, False]
    owner = order_owner(labels[0])
    assert {order_owner(label) for label in labels} == {owner}
    assert [row.strategy_name for row in opening_submissions(trader.event_store.events)] == [owner] * 2


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_two_owners_spelled_with_padding_still_have_a_budget_each(path):
    """The other half of per-owner counting: stripping the label must not
    collapse different owners into one bucket."""
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    first = await _opens(trader, path, ' orb_googl ', 3)
    second = await _opens(trader, path, '\tvwap.reclaim', 3)
    shut_down(trader)
    assert _accepted(first) == [True, True, False]
    assert _accepted(second) == [True, True, False]
    assert [row.strategy_name for row in opening_submissions(trader.event_store.events)] == [
        'orb_googl', 'orb_googl', 'vwap.reclaim', 'vwap.reclaim']


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('label', ['', '   ', ' strat ', '\tstrat\t', 'strat'], ids=repr)
async def test_the_per_strategy_turnover_cap_is_charged_to_the_owner_the_rows_are_stamped_with(path, label):
    """Cap 3,000 CAD per strategy per day. BUY 100 at 10.00 USD is 1,420 CAD:
    two fit and the third does not, however the owner's label is spelled - and
    the refusal names the owner the day's rows carry."""
    trader, _ = gate_trader(limits=RiskLimits(max_daily_open_notional_per_strategy=3_000.0))
    outcomes = [await place(trader, path, audit(), 'BUY', 100, limit=10.0, algo_name=label)
                for _ in range(4)]
    shut_down(trader)
    assert _accepted(outcomes) == [True, True, False, False]
    owner = order_owner(label)
    for refused in outcomes[2:]:
        assert (f'daily turnover cap for {owner}: $2,840 opened today + $1,420 this order > $3,000'
                in refused.error)
    assert [row.strategy_name for row in opening_submissions(trader.event_store.events)] == [owner] * 2


# --------------------------------------------------------------------------
# An exit is never refused: the state the fix newly refuses OPENS in
# --------------------------------------------------------------------------

_SPELLINGS = ['', '   ', ' strat ', '\tstrat\t', 'strat']


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('label', _SPELLINGS, ids=repr)
async def test_an_exit_goes_out_under_a_label_whose_hourly_budget_is_spent(path, label):
    """Held 500, limit 2. Two opens under the label spend its budget and the
    third is refused (for a blank or padded label on the expressive path that
    refusal is new). A close under the same label still goes out, whole, and
    is stamped as the exit it is; it consumed none of the budget either."""
    trader, books = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    books.hold(audit(), 500)
    assert _accepted(await _opens(trader, path, label, 3)) == [True, True, False]
    close = await place(trader, path, audit(), 'SELL', 40, limit=10.0, algo_name=label)
    again = await _opens(trader, path, label, 1)
    shut_down(trader)
    assert close.is_success(), close.error
    assert placed(trader)[-1] == (100, 'SELL', 40.0, 'LMT', 10.0)
    row = submissions(trader.event_store.events)[-1]
    assert (row.strategy_name, row.action, row.quantity, row.metadata.get('exit_class')) == (
        order_owner(label), 'SELL', 40.0, True)
    assert _accepted(again) == [False]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('label', _SPELLINGS, ids=repr)
async def test_with_no_hourly_budget_at_all_every_exit_still_goes_out(path, label):
    """``max_signals_per_hour = 0`` refuses every open. A market close and a
    limit close of the rest are placed as sent."""
    trader, books = gate_trader(limits=RiskLimits(max_signals_per_hour=0))
    books.hold(audit(), 500)
    refused = await place(trader, path, audit(), 'BUY', 1, limit=10.0, algo_name=label)
    first = await place(trader, path, audit(), 'SELL', 10, algo_name=label)
    rest = await place(trader, path, audit(), 'SELL', 490, limit=9.0, algo_name=label)
    shut_down(trader)
    assert not refused.is_success() and 'order rate limit exceeded: 0 >= 0/hour' in refused.error
    assert first.is_success(), first.error
    assert rest.is_success(), rest.error
    assert placed(trader) == [(100, 'SELL', 10.0, 'MKT', None), (100, 'SELL', 490.0, 'LMT', 9.0)]
    assert [row.metadata.get('exit_class') for row in submissions(trader.event_store.events)] == [True, True]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('label', _SPELLINGS, ids=repr)
async def test_the_reduction_of_a_flip_goes_out_when_its_opening_half_is_refused_for_the_order_rate(
        path, label):
    """Held 5, SELL 8 with no hourly budget: 5 close and are placed, 3 would
    open a short and are refused. The close is not held back by the refusal."""
    trader, books = gate_trader(limits=RiskLimits(max_signals_per_hour=0))
    books.hold(audit(), 5)
    result = await place(trader, path, audit(), 'SELL', 8, algo_name=label)
    shut_down(trader)
    assert placed(trader) == [(100, 'SELL', 5.0, 'MKT', None)]
    # (The direct path answers a part-placed order with a success that carries
    # the PARTIAL text, the expressive path with a failure: both say it.)
    assert 'PARTIAL' in result.error and 'order rate limit exceeded: 0 >= 0/hour' in result.error
    row, = submissions(trader.event_store.events)
    assert (row.quantity, row.metadata.get('exit_class')) == (5.0, True)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('label', _SPELLINGS, ids=repr)
async def test_an_exit_goes_out_when_the_owners_turnover_cap_is_spent(path, label):
    """Cap 1,500 CAD per strategy: one BUY 100 (1,420 CAD) fits, the next does
    not. Selling the 100 that were bought - and 400 more of the holding - is
    not opening notional and is never held against the cap."""
    trader, books = gate_trader(limits=RiskLimits(max_daily_open_notional_per_strategy=1_500.0))
    books.hold(audit(), 500)
    opens = [await place(trader, path, audit(), 'BUY', 100, limit=10.0, algo_name=label) for _ in range(2)]
    close = await place(trader, path, audit(), 'SELL', 500, algo_name=label)
    shut_down(trader)
    assert _accepted(opens) == [True, False]
    assert f'daily turnover cap for {order_owner(label)}' in opens[1].error
    assert close.is_success(), close.error
    assert placed(trader)[-1] == (100, 'SELL', 500.0, 'MKT', None)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('label', _SPELLINGS, ids=repr)
async def test_an_order_whose_position_cannot_be_read_is_an_open_under_every_spelling(path, label):
    """What "an exit" means in the tests above: an order the server classifies
    as one against the position the broker REPORTS, at the moment it
    classifies the order. An order whose position cannot be read is gated as
    an open, by design (unreadable is not held). A forex order has no
    concentration check, so it reaches the order rate - where, on the
    expressive path, a blank or padded label used to buy it an unlimited
    budget. SELL 20,000 EUR.USD with the positions feed down, limit 2: two go
    out, under every spelling.

    This is ONE of the orders that are refused now, were placed before, and
    MAY have been reducing a position. It is not the only one, and a stock
    does not always "end at the concentration check" in this state, as this
    docstring used to say: see the next test.

    Integration, batch 12 (unit D130b; the owner's answer of 2026-12-15 to
    Q15: "Refuse, as for stocks - Refused in both cases with the reason 'the
    position could not be read'; it goes out when sent again once the read
    works"): a currency-pair order whose position read FAILS no longer
    reaches the order rate. All four are refused for the position, on both
    paths and under every spelling, and nothing is submitted. (This test
    held: two go out, the third and the fourth are refused for the rate.)"""
    pair = Forex('EURUSD', conId=900)
    trader, books = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    books.quote(pair, bid=1.0890, ask=1.0892, last=1.0891)

    def positions_feed_down():
        raise ConnectionError('positions feed down')

    trader.get_positions = positions_feed_down
    outcomes = [await place(trader, path, pair, 'SELL', 20_000, limit=1.0, algo_name=label)
                for _ in range(4)]
    shut_down(trader)
    assert _accepted(outcomes) == [False, False, False, False]
    assert all('aggregate position could not be valued: the position could not be read; the order was not sent'
               in refused.error for refused in outcomes)
    rows = submissions(trader.event_store.events)
    assert [(row.strategy_name, bool(row.metadata.get('exit_class'))) for row in rows] == []


# The tests from here to the long-label section run on the staged stack: the
# production branch (every order under a durable intent in a real server order
# journal, the real event store), a broker that records what crosses the
# adapter, and a caller that names its own intent id, as the SDK's callers do.
# NetLiquidation is 100,000 USD; AUDIT is quoted 9.98 / 10.02, OTHER 19.90 /
# 20.10.

def _events(trader):
    """Every audit row on the real event store."""
    return trader.event_store.query_since(dt.datetime(2000, 1, 1))


async def _staged(stack, path, contract, action, quantity, *, limit, label, intent):
    """One order through ``path`` at the RPC handler, under the caller's own
    intent id. ``limit=None`` is a market order."""
    if path == 'expressive':
        spec = {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}
        return await stack.api.place_expressive_order(
            contract, action, quantity, spec, algo_name=label, client_intent_id=intent)
    return await stack.api.place_order_simple(
        contract, action, equity_amount=None, quantity=quantity, limit_price=limit,
        market_order=limit is None, algo_name=label, client_intent_id=intent)


def _listed_late(stack, reads_behind=3):
    """A new connection still receiving its positions: the first
    ``reads_behind`` position reads list the OTHER holding and not yet this
    one. Three is the look an order is given before it takes the account
    order lock and the server's classification of it under the lock (the
    split, the exit-class predicate); the read after that is the
    concentration check's."""
    listed = stack.trader.get_positions
    reads = []

    def get_positions():
        reads.append(1)
        if len(reads) <= reads_behind:
            return [Position(stack.trader.ib_account, staged_broker.other(), 50, 20.0)]
        return listed()

    stack.trader.get_positions = get_positions


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('label', ['', ' strat ', 'strat'], ids=repr)
async def test_a_stock_close_classified_before_its_holding_is_listed_meets_the_owners_spent_budget(
        tmp_path, path, label):
    """The other order that is refused now, was placed before, and MAY be
    reducing a position - a STOCK, with nothing unreadable about it.

    Held 1,500 AUDIT. The owner's hourly budget (2) is spent on two opens of
    OTHER. Then SELL 1500 LIMIT 9.97 under the label, sent while the server's
    position read does not yet list AUDIT: the server classifies the order
    against that read - an OPEN, by design - and the read the concentration
    check makes one step later lists the holding, so the position the order
    leaves is zero and the concentration check passes. What is left to stop
    it is the order rate. Under ``strat`` it always did, on both paths, and
    under any spelling on the direct path; on the expressive path ``''`` and
    ``' strat '`` named a bucket no row carries and the order was placed.

    (The same order sent when the read lists the holding is an exit and goes
    out whatever the budget: test_an_exit_goes_out_under_a_label_whose_
    hourly_budget_is_spent, above.)"""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=2)
    try:
        for index in range(2):
            opened = await _staged(stack, path, staged_broker.other(), 'BUY', 1, limit=20.0,
                                   label=order_owner(label), intent=f'open-{index}')
            assert opened.is_success(), opened.error
        before = len(stack.broker.sent)
        _listed_late(stack)
        close = await _staged(stack, path, staged_broker.audit(), 'SELL', 1500, limit=9.97,
                              label=label, intent='the-close')
        assert not close.is_success()
        assert 'order rate limit exceeded: 2 >= 2/hour' in close.error
        assert stack.broker.sent[before:] == [] and stack.broker.cancels == []
        assert [(row.strategy_name, row.symbol) for row in opening_submissions(_events(stack.trader))] == [
            (order_owner(label), 'OTHER')] * 2
    finally:
        stack.close()


# --------------------------------------------------------------------------
# A label that carries the delimiter itself
# --------------------------------------------------------------------------
#
# Trader.reserve_broker_order appends '|mmr:<intent id>' to a label. A label
# that already holds the delimiter is accepted there when what follows its
# LAST delimiter is the id of the intent the order is sent under - or nothing;
# anything else after it is refused ("foreign broker reference"). One that
# names its intent is sent as it was written; one with nothing after its last
# delimiter gets the intent id there (BUG-191: it used to be sent as written,
# naming no request). The audit writer stamps an accepted one with what stands
# before its FIRST delimiter.
#
# Both gate sites used to ask for such a label whole: 'strat|mmr:client-0' is
# a name no row carries, so its owner was never rate-limited, on EITHER path
# (measured before the repair: T T T T at limit 2 for every shape below, direct
# and expressive). The repair's own record said the direct gate site was only
# refactored. It was not: this is what changed there.

_CARRIES_THE_DELIMITER = {
    # shape: (the label for an order sent under `intent`, the owner its rows are stamped with)
    'its-own-intent-id': (lambda intent: f'strat|mmr:{intent}', 'strat'),
    'its-own-intent-id/padded-owner': (lambda intent: f' strat |mmr:{intent}', 'strat'),
    'its-own-intent-id/tabbed-owner': (lambda intent: f'\tstrat|mmr:{intent}', 'strat'),
    'its-own-intent-id/no-owner': (lambda intent: f'|mmr:{intent}', 'manual'),
    'nothing-after-the-delimiter': (lambda intent: 'strat|mmr:', 'strat'),
    'two-delimiters': (lambda intent: f'a|mmr:b|mmr:{intent}', 'a'),
}


def _sent_under(label, intent):
    """The reference an accepted label of this table reaches the broker
    under: the label as written, with the id of its request appended where
    nothing follows its last delimiter (BUG-191)."""
    return label + intent if label.endswith('|mmr:') else label


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('shape', list(_CARRIES_THE_DELIMITER))
async def test_a_label_that_carries_the_delimiter_is_counted_under_the_owner_its_rows_are_stamped_with(
        tmp_path, path, shape):
    """Limit 2, four opens, each under its own intent id and a label that
    names that id: two at most, on both paths. The third is refused with the
    count 2 - the rows the gate found under the owner - and nothing of it is
    reserved or sent."""
    label_for, owner = _CARRIES_THE_DELIMITER[shape]
    stack = staged_stack(tmp_path, held=0, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=2)
    try:
        outcomes = []
        for index in range(4):
            intent = f'client-{index}'
            outcomes.append(await _staged(stack, path, staged_broker.audit(), 'BUY', 1, limit=10.0,
                                          label=label_for(intent), intent=intent))
        assert _accepted(outcomes) == [True, True, False, False], [outcome.error for outcome in outcomes]
        for refused in outcomes[2:]:
            assert 'order rate limit exceeded: 2 >= 2/hour' in refused.error
            assert refused.not_submitted is True
        # what reached the broker carries the label as it was written - and,
        # where the label ended in the bare delimiter, the id of its request
        # behind it (BUG-191: such an order used to go out naming no request,
        # so nothing could match it to its own reservation) ...
        assert [sent.order_ref for sent in stack.broker.sent] == [
            _sent_under(label_for('client-0'), 'client-0'), _sent_under(label_for('client-1'), 'client-1')]
        assert [sent.order_ref.startswith(label_for(f'client-{index}'))
                for index, sent in enumerate(stack.broker.sent)] == [True, True]
        # ... and the rows the gate counts carry its owner
        assert [row.strategy_name for row in opening_submissions(_events(stack.trader))] == [owner] * 2
        assert {order_owner(sent.order_ref) for sent in stack.broker.sent} == {owner}
        assert len(stack.trader.server_order_journal().reservations(stack.trader.ib_account)) == 2
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('shape', ['its-own-intent-id', 'its-own-intent-id/padded-owner',
                                   'its-own-intent-id/no-owner'])
async def test_the_per_strategy_turnover_cap_is_charged_to_the_owner_of_a_label_that_carries_the_delimiter(
        tmp_path, path, shape):
    """The other budget the owner name selects. Cap 2,500 USD per strategy
    per day, BUY 100 at 10.00 is 1,000: two fit and the third does not, and
    the refusal names the owner the day's rows carry. Asked for whole, the
    label was charged nothing."""
    label_for, owner = _CARRIES_THE_DELIMITER[shape]
    stack = staged_stack(tmp_path, held=0, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_daily_open_notional_per_strategy=2_500.0)
    try:
        outcomes = []
        for index in range(3):
            intent = f'client-{index}'
            outcomes.append(await _staged(stack, path, staged_broker.audit(), 'BUY', 100, limit=10.0,
                                          label=label_for(intent), intent=intent))
        assert _accepted(outcomes) == [True, True, False], [outcome.error for outcome in outcomes]
        assert (f'daily turnover cap for {owner}: $2,000 opened today + $1,000 this order > $2,500'
                in outcomes[2].error)
        assert [row.strategy_name for row in opening_submissions(_events(stack.trader))] == [owner] * 2
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_label_that_names_another_intent_is_still_refused_by_the_reservation(tmp_path, path):
    """The other half of "the reservation accepts it": a label whose suffix
    names an intent that is not this order's is refused before anything is
    sent, as it was - it never reaches a second order to be counted."""
    stack = staged_stack(tmp_path, held=0, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=2)
    try:
        refused = await _staged(stack, path, staged_broker.audit(), 'BUY', 1, limit=10.0,
                                label='strat|mmr:someone-else', intent='client-0')
        assert not refused.is_success()
        assert stack.broker.sent == []
        assert stack.trader.server_order_journal().reservations(stack.trader.ib_account) == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('owner', ['strat', ' strat ', ''], ids=repr)
async def test_an_exit_under_a_label_that_carries_its_own_intent_id_goes_out_with_no_budget_at_all(
        tmp_path, path, owner):
    """The state such a label is newly refused OPENS in, with a position
    behind the order. Held 1,500, ``max_signals_per_hour = 0``: an open under
    the label is refused; SELL 500 LIMIT 0.01 and SELL 1000 MARKET under it
    are closes and go out whole, stamped as exits under the owner."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=0)
    try:
        opened = await _staged(stack, path, staged_broker.other(), 'BUY', 1, limit=20.0,
                               label=f'{owner}|mmr:an-open', intent='an-open')
        first = await _staged(stack, path, staged_broker.audit(), 'SELL', 500, limit=0.01,
                              label=f'{owner}|mmr:close-0', intent='close-0')
        rest = await _staged(stack, path, staged_broker.audit(), 'SELL', 1000, limit=None,
                             label=f'{owner}|mmr:close-1', intent='close-1')
        assert not opened.is_success() and 'order rate limit exceeded: 0 >= 0/hour' in opened.error
        assert first.is_success(), first.error
        assert rest.is_success(), rest.error
        assert [(sent.action, sent.quantity, sent.order_type, sent.limit_price) for sent in stack.broker.sent] == [
            ('SELL', 500.0, 'LMT', 0.01), ('SELL', 1000.0, 'MKT', None)]
        assert [(row.strategy_name, row.quantity, row.metadata.get('exit_class'))
                for row in submissions(_events(stack.trader))] == [
            (order_owner(owner), 500.0, True), (order_owner(owner), 1000.0, True)]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('owner', ['strat', ''], ids=repr)
async def test_an_exit_under_such_a_label_still_replaces_its_owners_working_stop(tmp_path, path, owner):
    """Held 1,500 with the owner's stop working on all of them, no hourly
    budget. The two closes under ``'<owner>|mmr:<intent>'`` cancel that stop
    to make room for themselves, as closes under the plain label do, and are
    left working in its place."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=0)
    try:
        stop = await stack.api.place_standalone_order(
            staged_broker.audit(), 'SELL', 1500, 'STP', aux_price=8.25, order_ref=owner)
        assert stop.is_success(), stop.error
        stop_id = stop.obj.order.orderId
        first = await _staged(stack, path, staged_broker.audit(), 'SELL', 500, limit=0.01,
                              label=f'{owner}|mmr:close-0', intent='close-0')
        rest = await _staged(stack, path, staged_broker.audit(), 'SELL', 1000, limit=None,
                             label=f'{owner}|mmr:close-1', intent='close-1')
        assert first.is_success(), first.error
        assert rest.is_success(), rest.error
        assert stack.broker.cancels == [stop_id]
        working = stack.broker.working(staged_broker.audit())
        assert [(sent.order_type, sent.action, sent.quantity) for sent in working] == [
            ('LMT', 'SELL', 500.0), ('MKT', 'SELL', 1000.0)]
    finally:
        stack.close()


# --------------------------------------------------------------------------
# A label that is not text
# --------------------------------------------------------------------------
#
# The SDK never sends one; an RPC peer can. Before the repair the direct gate
# site spelled the owner rule `(orderRef or '').strip() or 'manual'`, which
# raised on a number, a list, a boolean, a mapping: the order was refused
# before anything was reserved. order_owner answers str() of such a label, so
# with the site merely calling it the order passed the gate, reached
# Trader.reserve_broker_order - which journals the reservation and THEN fails
# on a label that is not text - and ended UNKNOWN with an unsettled
# reservation. That reservation is what the next exit on the same instrument
# and side is measured against. The refusal is therefore kept, explicitly, in
# TradeExecutioner.place_order. (bytes passed the old spelling - they have a
# .strip() - and ended UNKNOWN at the reservation; they are refused here too.)

_NOT_TEXT = [7, 1.5, True, ['strat'], {'strat': 1}, b'strat']


def _kind(label):
    return type(label).__name__


@pytest.mark.asyncio
@pytest.mark.parametrize('label', _NOT_TEXT, ids=_kind)
async def test_a_direct_open_under_a_label_that_is_not_text_is_not_sent_and_reserves_nothing(tmp_path, label):
    stack = staged_stack(tmp_path, held=0, other_held=50, gate=True)
    try:
        reply = await _staged(stack, 'direct', staged_broker.audit(), 'BUY', 5, limit=10.0,
                              label=label, intent='the-open')
        assert not reply.is_success()
        assert f'order label is not text ({_kind(label)})' in reply.error
        # a clean refusal: the reply says that nothing was sent, and nothing was
        assert reply.not_submitted is True
        assert stack.broker.sent == []
        row = stack.journal('the-open')
        assert (row['status'], row['orders']) == ('REJECTED', [])
        assert stack.trader.server_order_journal().reservations(stack.trader.ib_account) == []
        assert _events(stack.trader) == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('label', _NOT_TEXT, ids=_kind)
async def test_a_cover_goes_out_whole_after_a_direct_open_under_a_label_that_is_not_text(tmp_path, label):
    """Why the refusal has to come BEFORE the reservation. Flat; BUY 5 under
    the label is not sent. Then the account is short 5 (a short entry that was
    working has filled) and BUY 5 MARKET covers it: an exit. It goes out
    whole.

    With the gate site merely calling ``order_owner`` the first order left a
    reservation for BUY 5 behind and the cover was answered ``DEFERRED: BUY 5
    not placed: all 5 held are reserved ... by unconfirmed earlier sends``."""
    stack = staged_stack(tmp_path, held=0, other_held=50, gate=True)
    try:
        await _staged(stack, 'direct', staged_broker.audit(), 'BUY', 5, limit=10.0, label=label, intent='the-open')
        stack.broker.hold(staged_broker.audit(), -5)
        cover = await _staged(stack, 'direct', staged_broker.audit(), 'BUY', 5, limit=None,
                              label='global', intent='the-cover')
        assert cover.is_success(), cover.error
        assert [(sent.action, sent.quantity, sent.order_type) for sent in stack.broker.sent] == [('BUY', 5.0, 'MKT')]
        row, = submissions(_events(stack.trader))
        assert (row.quantity, row.metadata.get('exit_class')) == (5.0, True)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('label', ['', '   ', None, 0, False], ids=repr)
async def test_a_label_that_says_nothing_is_still_the_owner_manual_on_the_direct_path(label):
    """The refusal above is for a label that says something that is not text.
    One that says nothing - of whatever type - is 'manual' at the gate, as it
    always was on this path. (Without a durable intent, where the order goes
    on to be placed; under one, a blank label that is not text meets the
    reservation: the strict xfail at the end of this file.)"""
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    api = TraderServiceApi(trader)
    outcomes = [await api.place_order_simple(audit(), 'BUY', equity_amount=None, quantity=1, limit_price=10.0,
                                             market_order=False, algo_name=label)
                for _ in range(3)]
    shut_down(trader)
    assert _accepted(outcomes) == [True, True, False]
    assert 'order rate limit exceeded: 2 >= 2/hour' in outcomes[2].error
    assert [row.strategy_name for row in opening_submissions(trader.event_store.events)] == ['manual'] * 2


@pytest.mark.asyncio
@pytest.mark.parametrize('label', _NOT_TEXT, ids=_kind)
async def test_the_check_for_a_text_label_is_not_in_the_way_of_an_exit(label):
    """The check is in the branch an OPEN takes, and only there. Held 500, no
    hourly budget: a close under a label that is not text is not asked for a
    text label and reaches the placement as it did before. Here, without a
    durable intent, that means it is placed. (Under one it fails at the
    reservation, before the repair and after it: the strict xfail at the end
    of this file.)"""
    trader, books = gate_trader(limits=RiskLimits(max_signals_per_hour=0))
    books.hold(audit(), 500)
    close = await place(trader, 'direct', audit(), 'SELL', 100, limit=0.01, algo_name=label)
    shut_down(trader)
    assert close.is_success(), close.error
    assert placed(trader) == [(100, 'SELL', 100.0, 'LMT', 0.01)]


# --------------------------------------------------------------------------
# A label the broker reference cannot carry whole (repaired by D87, decision 27)
# --------------------------------------------------------------------------

# Under a durable intent the order reference is the label followed by
# '|mmr:<operation>:<32 hex digits>' and may be 255 bytes in all, so the label
# has what the suffix leaves: 255 - len('|mmr:expressive:') - 32 = 207 bytes on
# the expressive path, 255 - len('|mmr:simple:') - 32 = 211 on the direct one.
REFERENCE_BUDGET = {'expressive': 207, 'direct': 211}


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_longest_label_the_broker_reference_carries_whole_is_rate_limited(tmp_path, path):
    label = 'L' * REFERENCE_BUDGET[path]
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2), durable_dir=tmp_path)
    outcomes = await _opens(trader, path, label, 4)
    shut_down(trader)
    assert _accepted(outcomes) == [True, True, False, False]
    assert [row.strategy_name for row in opening_submissions(trader.event_store.events)] == [label] * 2
    assert [len(trade.order.orderRef.encode()) for trade in trader.placed] == [255, 255]


# REPAIRED (fix unit D87, owner decision 27: "count an over-long label as it is
# stamped"): both gate sites count such an opening under the owner its row
# will be stamped with - the label cut as the reservation cuts it. The test
# below was a strict xfail until then ("BUG-26, decision needed: 4").
@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_label_one_byte_too_long_for_the_broker_reference_is_rate_limited_too(tmp_path, path):
    """One byte more than fits. Limit 2, four opens: two at most.

    What happens instead is checked first, so that this fails for the stated
    reason and for no other: every order is accepted, and every row is stamped
    with the label less its last byte - a name the gate was never asked for."""
    label = 'L' * (REFERENCE_BUDGET[path] + 1)
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2), durable_dir=tmp_path)
    outcomes = await _opens(trader, path, label, 4)
    shut_down(trader)
    stamped = [row.strategy_name for row in opening_submissions(trader.event_store.events)]
    if len(placed(trader)) > 2 and stamped != [label[:-1]] * len(stamped):
        raise RuntimeError(f'not the pinned mechanism: rows are stamped {set(stamped)!r}')
    assert _accepted(outcomes) == [True, True, False, False]
    assert len(placed(trader)) == 2


# --------------------------------------------------------------------------
# The writer and both gate sites call the one rule
# --------------------------------------------------------------------------

def _tree(relative):
    return ast.parse((REPO / relative).read_text())


def _method(tree, class_name, name):
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name == class_name:
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and item.name == name:
                    return item
    raise AssertionError(f'{class_name}.{name} not found')


def _is_order_owner_call(node):
    return (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
            and node.func.id == 'order_owner' and len(node.args) == 1 and not node.keywords)


def _function(tree, name):
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == name:
            return node
    raise AssertionError(f'{name} not found')


def _pseudo_signals(function):
    return [node for node in ast.walk(function)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == 'Signal']


@pytest.mark.parametrize(('source', 'class_name', 'method', 'owner'), [
    ('trader/trading/executioner.py', 'TradeExecutioner', 'place_order', 'owner'),
    ('trader/trading/trading_runtime.py', 'Trader', '_place_expressive_order',
     'self.stamped_owner(algo_name)'),
])
def test_each_gate_site_names_its_bucket_with_the_owner_the_row_will_be_stamped_with(
        source, class_name, method, owner):
    """The pseudo-signal handed to ``RiskGate.evaluate`` carries the bucket to
    count in ``source_name``. On each order path exactly one is built, and its
    name is the owner the order's row WILL be stamped with:
    ``order_reference.stamped_owner`` of the label and the request the order
    is sent under - ``order_owner`` of the reference the reservation builds.
    Both ask the trader, which knows the request (``Trader.stamped_owner``;
    until unit W3 the expressive path asked the rule directly, with the same
    two arguments); the executioner holds the answer in the local ``owner``
    (the next test says what that local can be).

    (Restated by fix unit D87, owner decision 27. Until then each site called
    ``order_owner`` on the label as it was given, which is the stamp only
    while the reference carries the label whole.)"""
    signal, = _pseudo_signals(_method(_tree(source), class_name, method))
    names = [keyword.value for keyword in signal.keywords if keyword.arg == 'source_name']
    assert [ast.unparse(name) for name in names] == [owner], ast.unparse(signal)


def test_the_direct_gate_site_asks_the_trader_and_takes_only_a_name_for_an_answer():
    """``TradeExecutioner.place_order`` reaches the trader as it does for the
    reservation - through ``self.trader``, whatever stands there. The bucket
    is the trader's answer for the order's label; an answer that is not text
    names no bucket, and the opening is then counted under
    ``order_owner(label)``, the name this site asked for until D87. Nothing
    else is ever assigned to the name the pseudo-signal carries, and the label
    is the order's reference, read once."""
    function = _method(_tree('trader/trading/executioner.py'), 'TradeExecutioner', 'place_order')

    def assigned(name):
        return [node for node in ast.walk(function) if isinstance(node, ast.Assign)
                and any(isinstance(target, ast.Name) and target.id == name for target in node.targets)]

    assert [ast.unparse(node.value) for node in assigned('owner')] == [
        'self.trader.stamped_owner(order_ref)', 'order_owner(order_ref)']
    assert [ast.unparse(node.value) for node in assigned('order_ref')] == ["getattr(order, 'orderRef', '')"]
    fallback, = [node for node in ast.walk(function) if isinstance(node, ast.If)
                 and assigned('owner')[1] in node.body]
    assert ast.unparse(fallback.test) == 'not isinstance(owner, str)' and fallback.orelse == []


def test_the_traders_answer_and_the_rule_behind_both_gate_sites_end_in_order_owner():
    """``Trader.stamped_owner`` hands the label and the current request to
    ``order_reference.stamped_owner``, and every answer that function gives is
    ``order_owner(...)`` of something: the audit writer's rule, never a second
    spelling of it.

    (Restated by unit W3, the owner's answer of 2026-12-16: the trader asks
    the rule with its contracts first - ``checked_stamped_owner``, guarded and
    counted - and the plain rule is what the opening is counted under when a
    contract fails. Both are handed the same label and the same request, and
    every answer of both is ``order_owner(...)`` of something.)"""
    method = _method(_tree('trader/trading/trading_runtime.py'), 'Trader', 'stamped_owner')
    answer, = [node for node in ast.walk(method) if isinstance(node, ast.Return)]
    assert ast.unparse(answer.value) == (
        "self._asked_guarded('the owner an opening is counted under', "
        "lambda: checked_stamped_owner(label, intent), lambda: stamped_owner(label, intent))")
    request, = [node for node in ast.walk(method) if isinstance(node, ast.Assign)]
    assert ast.unparse(request) == 'intent = _CURRENT_INTENT.get()'
    for name in ('stamped_owner', 'checked_stamped_owner'):
        rule = _function(_tree('trader/trading/order_reference.py'), name)
        answers = [node.value for node in ast.walk(rule) if isinstance(node, ast.Return)]
        assert answers and all(_is_order_owner_call(value) for value in answers), [ast.unparse(a) for a in answers]


def test_the_two_gate_sites_are_the_only_pseudo_signals_on_the_order_path():
    """A third call site of the gate would need its own row in the test above."""
    for source in ('trader/trading/executioner.py', 'trader/trading/trading_runtime.py',
                   'trader/messaging/trader_service_api.py'):
        tree = _tree(source)
        expected = {'trader/trading/executioner.py': 1, 'trader/trading/trading_runtime.py': 1}.get(source, 0)
        assert len(_pseudo_signals(tree)) == expected, source


def test_the_audit_writer_stamps_a_row_with_order_owner():
    writer = _method(_tree('trader/trading/executioner.py'), 'TradeExecutioner', '_log_event')
    stamps = [node for node in ast.walk(writer)
              if isinstance(node, ast.Assign)
              and any(isinstance(target, ast.Name) and target.id == 'strategy_name' for target in node.targets)]
    assert stamps and all(_is_order_owner_call(node.value) for node in stamps), [ast.unparse(s) for s in stamps]


@pytest.mark.parametrize('source', ['trader/trading/executioner.py', 'trader/trading/trading_runtime.py',
                                    'trader/trading/risk_gate.py', 'trader/trading/gate_decision.py'])
def test_no_order_path_module_spells_the_owner_rule_for_itself(source):
    """``... or 'manual'`` is how the rule was written inline, three times and
    two ways. It lives in ``order_reference.order_owner`` and nowhere else."""
    inline = [ast.unparse(node) for node in ast.walk(_tree(source))
              if isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or)
              and isinstance(node.values[-1], ast.Constant) and node.values[-1].value == 'manual']
    assert inline == []


# --------------------------------------------------------------------------
# A label that is not text met the reservation (in no register; repaired by D35)
# --------------------------------------------------------------------------
#
# REPAIRED (fix unit D35, owner decision 4: "no exit cancelled before every
# refusal knowable in advance has passed"): whether the label can carry the
# request's id is asked by Trader.prepare_broker_order, before anything is
# cancelled for the order and before anything is journaled, so such an order
# is refused with nothing left behind. The test below was a strict xfail until then; what
# follows is the finding as it was written.
#
# Trader.reserve_broker_order journals the reservation and then asks
# `'|mmr:' not in order.orderRef`, which raises for a label that is not text.
# Whatever reaches it under such a label is therefore not sent, is answered
# UNKNOWN, and leaves an unsettled reservation on its instrument and side:
# capacity the next exit there is clamped or deferred by, until the claim is
# retired (measured: SELL 100 of 1,500 held under the label 7 is not sent, and
# the close of all 1,500 that follows goes out for 1,400). What reaches it:
#
#   * on the expressive path, any order under a label that is not text - its
#     gate site never raised on one;
#   * on the direct path, an OPENING order under a blank label that is not
#     text (0, False: it says nothing, so the gate counts it under 'manual');
#   * on both paths an EXIT under a label that is not text, which no gate
#     looks at.
#
# Identically before the BUG-26 repair and after it (run on both trees). The
# repair keeps the one refusal that existed - the direct gate site's, for an
# opening order - and adds none: where a label that is not text should be
# refused, and whether an exit under one should go out, is not this unit's.
# Stated as what should hold, so that it fails loudly on the day it does.

_MEETS_THE_RESERVATION = [
    # (id, path, action, held, label)
    ('open/expressive/int', 'expressive', 'BUY', 0, 7),
    ('open/expressive/bytes', 'expressive', 'BUY', 0, b'strat'),
    ('open/direct/zero', 'direct', 'BUY', 0, 0),
    ('exit/direct/int', 'direct', 'SELL', 500, 7),
    ('exit/expressive/int', 'expressive', 'SELL', 500, 7),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(('name', 'path', 'action', 'held', 'label'), _MEETS_THE_RESERVATION,
                         ids=[row[0] for row in _MEETS_THE_RESERVATION])
async def test_an_order_under_a_label_that_is_not_text_is_sent_or_leaves_nothing_behind(
        tmp_path, name, path, action, held, label):
    """What happens instead is checked first, so that this fails for the
    stated reason and for no other: nothing reaches the broker, the intent is
    UNKNOWN, and exactly one reservation - this order's - is left."""
    stack = staged_stack(tmp_path, held=held, other_held=50, gate=True)
    try:
        reply = await _staged(stack, path, staged_broker.audit(), action, 5, limit=10.0,
                              label=label, intent='the-order')
        left = [(row['action'], row['quantity'])
                for row in stack.trader.server_order_journal().reservations(stack.trader.ib_account)]
        if not reply.is_success():
            status = (stack.journal('the-order') or {}).get('status')
            if stack.broker.sent or (left and (left != [(action, 5.0)] or status != 'UNKNOWN')):
                raise RuntimeError(f'not the pinned mechanism: sent {stack.broker.sent!r}, left {left!r}, '
                                   f'intent {status!r}, reply {reply.error!r}')
        assert reply.is_success() or left == []
    finally:
        stack.close()
