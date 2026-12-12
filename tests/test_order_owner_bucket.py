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
    order whose position cannot be read is an open, under every spelling);
  * the rule itself (``order_owner``), as a table and as properties;
  * that the writer and both gate sites call it, read from the source.

HARM: an owner places more opening orders in an hour, or more opening notional
in a day, than the limit it was given, because of how its label is spelled.

NOT fixed, and pinned here as it is found (the owner's decision 4): a label
longer than the broker reference can carry is CUT when the reference is built,
after the gate has counted - its rows are stamped with the cut name and
counted under the whole one, on both paths. And a caller that changes its
label per order still has one bucket per label.
"""

from __future__ import annotations

import ast
import asyncio
import datetime as dt
import pathlib
import tempfile

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st
from ib_async import Forex

from gate_harness import (PATHS, GateClock, audit, gate_trader, opening_submissions, place, placed,
                          shut_down, submissions)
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
    as one against the position the broker REPORTS. An order whose position
    cannot be read is gated as an open, by design (unreadable is not held).
    For a stock that ends at the concentration check. A forex order has none,
    so it reaches the order rate - where, on the expressive path, a blank or
    padded label used to buy it an unlimited budget. SELL 20,000 EUR.USD with
    the positions feed down, limit 2: two go out, under every spelling.

    This is the one order that is refused now, was placed before, and MAY
    have been reducing a position nobody could read."""
    pair = Forex('EURUSD', conId=900)
    trader, books = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    books.quote(pair, bid=1.0890, ask=1.0892, last=1.0891)

    def positions_feed_down():
        raise ConnectionError('positions feed down')

    trader.get_positions = positions_feed_down
    outcomes = [await place(trader, path, pair, 'SELL', 20_000, limit=1.0, algo_name=label)
                for _ in range(4)]
    shut_down(trader)
    assert _accepted(outcomes) == [True, True, False, False]
    assert all('order rate limit exceeded: 2 >= 2/hour' in refused.error for refused in outcomes[2:])
    rows = submissions(trader.event_store.events)
    assert [(row.strategy_name, bool(row.metadata.get('exit_class'))) for row in rows] == [
        (order_owner(label), False)] * 2


# --------------------------------------------------------------------------
# NOT fixed: a label the broker reference cannot carry whole (decision 4)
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


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-26, decision needed: 4 - a label longer than the broker reference can carry is cut when '
    'the reference is built, AFTER the gate has counted: its rows are stamped with the cut name '
    'and counted under the whole one, on both paths, so such an owner is never rate-limited. '
    'Whether the limit bounds the account, and what an over-long label is, is the owner\'s'))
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


def _pseudo_signals(function):
    return [node for node in ast.walk(function)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == 'Signal']


@pytest.mark.parametrize(('source', 'class_name', 'method'), [
    ('trader/trading/executioner.py', 'TradeExecutioner', 'place_order'),
    ('trader/trading/trading_runtime.py', 'Trader', '_place_expressive_order'),
])
def test_each_gate_site_names_its_bucket_with_order_owner(source, class_name, method):
    """The pseudo-signal handed to ``RiskGate.evaluate`` carries the bucket to
    count in ``source_name``. On each order path exactly one is built, and its
    name is ``order_owner(...)``."""
    signal, = _pseudo_signals(_method(_tree(source), class_name, method))
    names = [keyword.value for keyword in signal.keywords if keyword.arg == 'source_name']
    assert len(names) == 1 and _is_order_owner_call(names[0]), ast.unparse(signal)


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
