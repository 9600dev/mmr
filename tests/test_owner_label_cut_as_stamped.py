"""An over-long owner label is counted as it is stamped (fix unit D87; BUG-26, second half).

Owner decision 27, the recommendation the answer accepts: "... and count an
over-long label as it is stamped."

Under a durable intent the order reference is the owner label followed by
``|mmr:<intent id>`` and the broker keeps 255 bytes of it, so
``Trader.reserve_broker_order`` CUTS a label that does not fit. The audit
writer stamps the ``ORDER_SUBMITTED`` row with the owner read back from that
reference - the cut name - while both gate sites counted under the label as it
was given: a name no row carries. Measured on the tree before this unit, limit
2: four opens under a label of 208 bytes (expressive) / 212 bytes (direct)
were all accepted, and a per-strategy turnover cap charged the owner nothing.

What is stated here:

  1. the owner an opening is counted under is the owner its row is stamped
     with - the label cut exactly as the reservation cuts it for THIS request
     (by bytes, never through a character, with the room this request's id
     leaves);
  2. with no intent (a trader without a journal) nothing is cut and nothing
     changes;
  3. the reference sent to the broker is unchanged, byte for byte - compared
     with the expression as it stood inline in ``reserve_broker_order``,
     copied here (``_reference_as_it_was_built``);
  4. EXITS: in the state an opening is newly refused in - the stamped owner's
     budget spent, or no budget at all - a plain close, a partial close, a
     close beside another owner's working stop, the reduction half of a
     position-crossing order and a strategy's close all go out as they did.
     The same tests pass on the tree before the unit (run there for the
     hand-over): nothing an exit sends differs.

Not settled here, and stated so that nobody reads it as covered: two different
long labels that share the bytes the reference keeps are stamped alike and so
share one bucket; and one long label sent under intent ids of DIFFERENT
lengths is cut at different places, stamped under different names and so
counted in different buckets (pinned below as it is found: the count follows
the stamp).

Found while this was written, in no register, and NOT changed by this unit
(the same on the tree before it): a close under an over-long label beside a
stop placed under that SAME label is DEFERRED as "owned elsewhere". Reduction
coordination names the close's owner from its label before the reservation
has cut it (``TradeExecutioner._owner_class``) and the stop's owner from its
reference after, so one owner reads as two. That is why the exit beside a
working stop is sent here beside ANOTHER owner's stop.

Every number here is invented for the test.
"""

from __future__ import annotations

import ast
import datetime as dt
import pathlib

import pytest
from hypothesis import example, given, settings, strategies as st

import staged_broker
from gate_harness import (PATHS, GateClock, audit, gate_trader, opening_submissions, place, placed,
                          shut_down, submissions)
from staged_broker import staged_stack
from trader.trading.order_reference import broker_reference, order_owner, split_order_reference, stamped_owner
from trader.trading.risk_gate import RiskLimits

REPO = pathlib.Path(__file__).resolve().parent.parent
NOON = dt.datetime(2026, 5, 6, 12, 0, 0)

# What the suffix '|mmr:<operation>:<32 hex digits>' of the SDK-less harness
# leaves a label of the 255 bytes: 207 on the expressive path, 211 on the
# direct one.
REFERENCE_BUDGET = {'expressive': 207, 'direct': 211}


@pytest.fixture(autouse=True)
def _every_test_runs_at_noon(monkeypatch):
    return GateClock(NOON).install(monkeypatch)


def _reference_as_it_was_built(label: str, intent_id: str) -> str:
    """The expression that stood inline in ``Trader.reserve_broker_order``
    before this unit, statement for statement (with the refusal
    ``prepare_broker_order`` makes ahead of it). The oracle for "unchanged,
    byte for byte"."""
    bare = isinstance(label, str) and label.endswith('|mmr:')
    if bare:
        label = label[:-len('|mmr:')]
    if bare or '|mmr:' not in label:
        suffix = f'|mmr:{intent_id}'
        if len(suffix.encode()) > 200:
            raise ValueError('client_intent_id is too long for broker recovery identity')
        prefix = label.encode()[:max(0, 255 - len(suffix.encode()))].decode(errors='ignore')
        return prefix + suffix
    return label


def _is_an_owner_name(owner) -> bool:
    """Never empty, no padding, no delimiter: a name a row can be stamped with
    and a bucket can be asked for."""
    return isinstance(owner, str) and bool(owner) and owner == owner.strip() and '|mmr:' not in owner


def _accepted(outcomes):
    return [outcome.is_success() for outcome in outcomes]


def _events(trader):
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


# --------------------------------------------------------------------------
# The rule: broker_reference is the expression as it stood; stamped_owner is
# the owner of what it builds
# --------------------------------------------------------------------------

# Text as labels carry it: one-, two-, three- and four-byte characters,
# padding, and the delimiter's own characters.
_LABEL_TEXT = st.text(alphabet=st.sampled_from(list('abL \t|mr:') + ['é', 'ß', '€', '漢', '😀']), max_size=300)
_LABELS = st.one_of(
    _LABEL_TEXT,
    st.builds(lambda head, tail: f'{head}|mmr:{tail}', _LABEL_TEXT, st.text(alphabet='abc-:', max_size=12)),
    st.builds(lambda head: f'{head}|mmr:', _LABEL_TEXT))
# Intent ids as _run_order_intent admits them: text, at most 160 bytes, no delimiter.
_INTENTS = (st.text(alphabet=st.sampled_from(list('abc:-_0123456789') + ['é', '漢']), min_size=1, max_size=160)
            .filter(lambda intent: len(intent.encode()) <= 160 and '|mmr:' not in intent))


@settings(max_examples=600, deadline=None)
@example(label='L' * 208, intent='expressive:' + '0' * 32)
@example(label='é' * 104, intent='expressive:' + '0' * 32)      # 208 bytes: the cut may not split the 104th
@example(label='strat|mmr:', intent='client-0')                # the bare delimiter (BUG-191)
@example(label='L' * 300 + '|mmr:client-0', intent='client-0')  # names its request: sent as written
@given(label=_LABELS, intent=_INTENTS)
def test_the_broker_reference_is_the_expression_as_it_stood(label, intent):
    reference = broker_reference(label, intent)
    assert reference == _reference_as_it_was_built(label, intent)
    # a reference that is BUILT fits the broker's 255 bytes and names its
    # request; a label that already names a request is sent as written
    built = label.endswith('|mmr:') or '|mmr:' not in label
    if built:
        assert len(reference.encode()) <= 255
        assert split_order_reference(reference)[1] == intent
    else:
        assert reference == label
    # the owner counted is the owner of that reference: what the audit writer
    # will read back from the order
    assert stamped_owner(label, intent) == order_owner(reference)
    assert _is_an_owner_name(stamped_owner(label, intent))
    # and a label the reference carries whole is counted as it always was
    if len(label.encode()) + len(f'|mmr:{intent}'.encode()) <= 255:
        assert stamped_owner(label, intent) == order_owner(label)


@pytest.mark.parametrize(('label', 'intent', 'owner'), [
    # cut by BYTES: 255 - len('|mmr:client-0') = 242 bytes of label
    ('L' * 243, 'client-0', 'L' * 242),
    ('é' * 122, 'client-0', 'é' * 121),              # 244 bytes -> 242: 121 whole characters
    ('é' * 121 + 'L', 'client-0', 'é' * 121),        # 243 bytes -> 242
    ('L' + 'é' * 121, 'client-0', 'L' + 'é' * 120),  # 243 bytes -> 242 splits the last: it is dropped whole
    ('漢' * 81, 'client-0', '漢' * 80),               # 243 bytes -> 242: 80 whole characters (240 bytes)
    # the room is what THIS request's id leaves
    ('L' * 243, 'c', 'L' * 243),                     # 255 - 6 = 249: fits
    ('L' * 250, 'c', 'L' * 249),
    ('L' * 243, 'client-' + '0' * 93, 'L' * 150),    # 255 - 105
    # what is left of the cut is an owner like any other
    ('L' * 241 + '  ' + 'x' * 9, 'client-0', 'L' * 241),   # the cut ends in padding: stripped
    (' ' * 300, 'client-0', 'manual'),                      # nothing but padding is left
    # a label that names its request is not cut, whatever its length
    ('L' * 300 + '|mmr:client-0', 'client-0', 'L' * 300),
], ids=lambda value: None if not isinstance(value, str) else f'{len(value.encode())}b')
def test_the_owner_an_over_long_label_is_stamped_with(label, intent, owner):
    assert stamped_owner(label, intent) == owner
    assert order_owner(_reference_as_it_was_built(label, intent)) == owner


@settings(max_examples=200, deadline=None)
@given(label=st.one_of(_LABELS, st.none()), intent=st.sampled_from([None, '']))
def test_with_no_intent_the_label_is_not_cut(label, intent):
    assert stamped_owner(label, intent) == order_owner(label)
    assert _is_an_owner_name(stamped_owner(label, intent))


@pytest.mark.parametrize(('label', 'intent'), [
    (7, 'client-0'), (1.5, 'client-0'), (True, 'client-0'), (['strat'], 'client-0'), (b'strat', 'client-0'),
    (0, 'client-0'), (None, 'client-0'),
    ('strat\ud800', 'client-0'),          # text no reference can be encoded from
    ('L' * 300, 'c\ud800'),
    ('L' * 300, 'c' * 196),               # an id whose suffix is 201 bytes: no reference is built
    ('L' * 300, 7),
], ids=repr)
def test_where_no_reference_can_be_built_the_owner_is_the_one_asked_for_until_now(label, intent):
    """``stamped_owner`` runs at the gate sites, where ``order_owner`` never
    raised: an order no reference can be built for is refused by
    ``Trader.prepare_broker_order`` before it is reserved, as it was."""
    assert stamped_owner(label, intent) == order_owner(label)
    assert _is_an_owner_name(stamped_owner(label, intent))


def test_a_reference_is_refused_for_an_id_that_does_not_fit_with_the_words_it_was():
    assert len(broker_reference('strat', 'c' * 195).encode()) == 205
    with pytest.raises(ValueError, match='client_intent_id is too long for broker recovery identity'):
        broker_reference('strat', 'c' * 196)


# --------------------------------------------------------------------------
# Through both paths: 206, 207, 208 bytes (and 210, 211, 212)
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('over', [-1, 0, 1, 2, 40])
async def test_the_third_opening_is_refused_at_a_limit_of_two_whatever_the_labels_length(tmp_path, path, over):
    """One byte short of the room, exactly the room, one byte over, two, forty:
    two opens go out and the next two are refused for the order rate with the
    count 2 - the rows the gate found under the owner they are stamped with."""
    budget = REFERENCE_BUDGET[path]
    label = 'L' * (budget + over)
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2), durable_dir=tmp_path)
    outcomes = [await place(trader, path, audit(), 'BUY', 1, limit=10.0, algo_name=label) for _ in range(4)]
    shut_down(trader)
    assert _accepted(outcomes) == [True, True, False, False], [outcome.error for outcome in outcomes]
    for refused in outcomes[2:]:
        assert 'order rate limit exceeded: 2 >= 2/hour' in refused.error
    assert len(placed(trader)) == 2
    stamped = [row.strategy_name for row in opening_submissions(trader.event_store.events)]
    assert stamped == [label[:budget]] * 2
    for trade in trader.placed:
        # the reference that reached the broker: unchanged, byte for byte
        intent = split_order_reference(trade.order.orderRef)[1]
        assert trade.order.orderRef == _reference_as_it_was_built(label, intent)
        assert len(trade.order.orderRef.encode()) == min(255, len(label) + 255 - budget)
        assert stamped_owner(label, intent) == label[:budget]


_STAGED = [
    # (id, label, the length of each request's id)
    ('ascii/short-id', 'L' * 260, 8),
    ('ascii/long-id', 'L' * 260, 100),
    ('ascii/longest-id', 'L' * 260, 160),
    ('two-byte/short-id', 'é' * 130, 8),         # 260 bytes; 242 kept: 121 characters
    ('two-byte/odd-room', 'é' * 130, 9),         # 241 bytes of room: 120 characters, the 121st dropped whole
    ('three-byte/short-id', '漢' * 90, 8),
    ('four-byte/short-id', '😀' * 70, 8),
    ('padded-at-the-cut', 'L' * 240 + '    ' + 'x' * 30, 8),
    ('fits', 'L' * 242, 8),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('name', 'label', 'id_length'), _STAGED, ids=[row[0] for row in _STAGED])
async def test_the_gate_counts_under_the_owner_the_real_reservation_stamps(tmp_path, path, name, label, id_length):
    """The production branch - every order under a durable intent in a real
    order journal, the real event store - with the caller naming its own
    intent id. Limit 2, four opens, each under its own id of ``id_length``
    bytes: two at most; the rows carry ``stamped_owner(label, id)``; and what
    crossed the broker adapter is the reference as it was always built."""
    stack = staged_stack(tmp_path, held=0, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=2)
    intents = [f'{index}'.rjust(id_length, 'i') for index in range(4)]
    try:
        outcomes = [await _staged(stack, path, staged_broker.audit(), 'BUY', 1, limit=10.0, label=label, intent=intent)
                    for intent in intents]
        assert _accepted(outcomes) == [True, True, False, False], [outcome.error for outcome in outcomes]
        for refused in outcomes[2:]:
            assert 'order rate limit exceeded: 2 >= 2/hour' in refused.error
            assert refused.not_submitted is True
        owner = stamped_owner(label, intents[0])
        assert {stamped_owner(label, intent) for intent in intents} == {owner}
        assert [row.strategy_name for row in opening_submissions(_events(stack.trader))] == [owner] * 2
        assert [sent.order_ref for sent in stack.broker.sent] == [
            _reference_as_it_was_built(label, intent) for intent in intents[:2]]
        assert all(len(sent.order_ref.encode()) <= 255 for sent in stack.broker.sent)
        assert len(stack.trader.server_order_journal().reservations(stack.trader.ib_account)) == 2
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_per_strategy_turnover_cap_is_charged_to_the_owner_an_over_long_label_is_stamped_with(
        tmp_path, path):
    """The other budget the owner name selects. Cap 2,500 per strategy per
    day, BUY 100 at 10.00 is 1,000: two fit and the third does not, and the
    refusal names the owner the day's rows carry. Asked for whole, the label
    was charged nothing."""
    label = 'S' * 270
    stack = staged_stack(tmp_path, held=0, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_daily_open_notional_per_strategy=2_500.0)
    try:
        outcomes = [await _staged(stack, path, staged_broker.audit(), 'BUY', 100, limit=10.0,
                                  label=label, intent=f'client-{index}') for index in range(3)]
        owner = 'S' * 242
        assert _accepted(outcomes) == [True, True, False], [outcome.error for outcome in outcomes]
        assert f'daily turnover cap for {owner}: $2,000 opened today + $1,000 this order > $2,500' in outcomes[2].error
        assert [row.strategy_name for row in opening_submissions(_events(stack.trader))] == [owner] * 2
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_with_no_intent_an_over_long_label_is_counted_and_sent_whole(path):
    """A trader without a journal: no request id, so nothing is appended and
    nothing is cut. The label is the reference, the rows carry it whole, and
    the limit held before this unit as it does now."""
    label = 'L' * 300
    trader, _ = gate_trader(limits=RiskLimits(max_signals_per_hour=2))
    outcomes = [await place(trader, path, audit(), 'BUY', 1, limit=10.0, algo_name=label) for _ in range(4)]
    shut_down(trader)
    assert _accepted(outcomes) == [True, True, False, False]
    assert [row.strategy_name for row in opening_submissions(trader.event_store.events)] == [label] * 2
    assert [trade.order.orderRef for trade in trader.placed] == [label] * 2


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_one_long_label_under_ids_of_different_lengths_has_a_bucket_per_stamp(tmp_path, path):
    """NOT settled by this unit; pinned as it is found. The room a label has
    is what its request's id leaves, so one over-long label sent under ids of
    different lengths is cut at different places, STAMPED under different
    names and - counted as it is stamped - has a budget per name. (Before the
    unit it had no limit at all.) Labels are not validated or shortened at
    the RPC; whether they should be is the owner's."""
    label = 'L' * 260
    stack = staged_stack(tmp_path, held=0, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=1)
    try:
        outcomes = [await _staged(stack, path, staged_broker.audit(), 'BUY', 1, limit=10.0, label=label, intent=intent)
                    for intent in ('a-1', 'a-2', 'bb-1', 'bb-2')]
        assert _accepted(outcomes) == [True, False, True, False], [outcome.error for outcome in outcomes]
        assert [row.strategy_name for row in opening_submissions(_events(stack.trader))] == ['L' * 247, 'L' * 246]
    finally:
        stack.close()


# --------------------------------------------------------------------------
# An exit is never refused: the states an opening is newly refused in
# --------------------------------------------------------------------------
#
# Each of these passes on the tree before the unit as well: what an exit
# sends, cancels and is stamped with does not depend on it. (The openings
# beside them are the difference, and only they.)

LONG = 'orb_audit_' + 'L' * 250          # 260 bytes: too long for any reference


def _owner_as_stamped(label, intent):
    """The owner the audit writer reads back from the reference an exit under
    ``label`` is sent under - by the expression as it stood, so that these
    tests say the same thing on the tree before the unit."""
    return order_owner(_reference_as_it_was_built(label, intent))


def _sent(stack):
    return [(sent.action, sent.quantity, sent.order_type, sent.limit_price, sent.order_ref)
            for sent in stack.broker.sent]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_plain_close_and_a_partial_close_go_out_with_no_hourly_budget_at_all(tmp_path, path):
    """Held 1,500, ``max_signals_per_hour = 0``. SELL 500 LIMIT 0.01 (a part)
    and SELL 1000 MARKET (the rest) under the over-long label go out whole,
    under the references they always carried, stamped as exits."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=0)
    try:
        part = await _staged(stack, path, staged_broker.audit(), 'SELL', 500, limit=0.01, label=LONG, intent='close-0')
        rest = await _staged(stack, path, staged_broker.audit(), 'SELL', 1000, limit=None, label=LONG, intent='close-1')
        assert part.is_success(), part.error
        assert rest.is_success(), rest.error
        assert _sent(stack) == [
            ('SELL', 500.0, 'LMT', 0.01, _reference_as_it_was_built(LONG, 'close-0')),
            ('SELL', 1000.0, 'MKT', None, _reference_as_it_was_built(LONG, 'close-1'))]
        assert stack.broker.cancels == []
        assert [(row.strategy_name, row.quantity, row.metadata.get('exit_class'))
                for row in submissions(_events(stack.trader))] == [
            (LONG[:243], 500.0, True), (LONG[:243], 1000.0, True)]
        assert _owner_as_stamped(LONG, 'close-0') == LONG[:243]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_close_goes_out_when_the_stamped_owners_budget_is_spent(tmp_path, path):
    """Limit 2, spent by two opens of OTHER under the very name the close's
    row will be stamped with - the bucket an opening under the over-long
    label is now counted in. The close of AUDIT under the over-long label is
    not an opening and goes out whole."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=2)
    try:
        for index in range(2):
            opened = await _staged(stack, path, staged_broker.other(), 'BUY', 1, limit=20.0,
                                   label=_owner_as_stamped(LONG, 'close-0'), intent=f'open-{index}')
            assert opened.is_success(), opened.error
        before = len(stack.broker.sent)
        close = await _staged(stack, path, staged_broker.audit(), 'SELL', 1500, limit=None, label=LONG, intent='close-0')
        assert close.is_success(), close.error
        assert _sent(stack)[before:] == [('SELL', 1500.0, 'MKT', None, _reference_as_it_was_built(LONG, 'close-0'))]
        row = submissions(_events(stack.trader))[-1]
        assert (row.strategy_name, row.quantity, row.metadata.get('exit_class')) == (
            _owner_as_stamped(LONG, 'close-0'), 1500.0, True)
        assert [row.strategy_name for row in opening_submissions(_events(stack.trader))] == [
            _owner_as_stamped(LONG, 'close-0')] * 2
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_close_beside_a_working_stop_goes_out_whole_and_leaves_the_stop_working(tmp_path, path):
    """Held 1,500, another owner's stop working on 500 of them, no hourly
    budget. SELL 400 LIMIT 0.01 and SELL 600 MARKET under the over-long label
    fit beside the stop: both go out whole, nothing is cancelled, and the stop
    is still working.

    (Beside a stop placed under the SAME over-long label the close is
    DEFERRED, before this unit and after it: reduction coordination compares
    the label as the close carries it - whole - with the owner read from the
    stop's reference - cut - and takes them for two owners. Found while this
    was written; it is not this unit's and nothing here changes it.)"""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=0)
    try:
        stop = await stack.api.place_standalone_order(
            staged_broker.audit(), 'SELL', 500, 'STP', aux_price=8.25, order_ref='desk_stop',
            client_intent_id='stop-0')
        assert stop.is_success(), stop.error
        part = await _staged(stack, path, staged_broker.audit(), 'SELL', 400, limit=0.01, label=LONG, intent='close-0')
        rest = await _staged(stack, path, staged_broker.audit(), 'SELL', 600, limit=None, label=LONG, intent='close-1')
        assert part.is_success(), part.error
        assert rest.is_success(), rest.error
        assert stack.broker.cancels == []
        assert [(sent.order_type, sent.action, sent.quantity, sent.order_ref)
                for sent in stack.broker.working(staged_broker.audit())] == [
            ('STP', 'SELL', 500.0, 'desk_stop|mmr:stop-0'),
            ('LMT', 'SELL', 400.0, _reference_as_it_was_built(LONG, 'close-0')),
            ('MKT', 'SELL', 600.0, _reference_as_it_was_built(LONG, 'close-1'))]
        assert [(row.strategy_name, row.quantity, row.metadata.get('exit_class'))
                for row in submissions(_events(stack.trader))][1:] == [
            (_owner_as_stamped(LONG, 'close-0'), 400.0, True), (_owner_as_stamped(LONG, 'close-1'), 600.0, True)]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_reduction_of_a_position_crossing_order_goes_out_when_its_opening_half_is_refused(tmp_path, path):
    """Held 5, SELL 8 MARKET under the over-long label with no hourly budget:
    5 close and are placed, 3 would open a short and are refused for the
    order rate. The close is not held back by the refusal."""
    stack = staged_stack(tmp_path, held=5, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=0)
    try:
        result = await _staged(stack, path, staged_broker.audit(), 'SELL', 8, limit=None, label=LONG, intent='flip-0')
        assert 'PARTIAL' in result.error and 'order rate limit exceeded: 0 >= 0/hour' in result.error
        assert _sent(stack) == [('SELL', 5.0, 'MKT', None, _reference_as_it_was_built(LONG, 'flip-0'))]
        row, = submissions(_events(stack.trader))
        assert (row.strategy_name, row.quantity, row.metadata.get('exit_class')) == (
            _owner_as_stamped(LONG, 'flip-0'), 5.0, True)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_strategys_close_goes_out_when_its_stamped_owner_has_no_budget_left(tmp_path):
    """A strategy's close reaches the trader as the executor sends it: the
    expressive call, labelled with the strategy's name, under an intent id of
    the executor's own making (longer than the SDK's). Held 140; the
    strategy's hourly budget (1) is spent by its own entry in OTHER; its
    close of all 140 AUDIT goes out whole."""
    intent = 'auto-exec:' + LONG[:40] + ':100:close:0001'
    stack = staged_stack(tmp_path, held=140, other_held=50, gate=True)
    stack.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=1)
    try:
        entry = await _staged(stack, 'expressive', staged_broker.other(), 'BUY', 1, limit=20.0,
                              label=LONG, intent=intent.replace('close', 'open1'))
        close = await _staged(stack, 'expressive', staged_broker.audit(), 'SELL', 140, limit=None,
                              label=LONG, intent=intent)
        assert entry.is_success(), entry.error
        assert close.is_success(), close.error
        assert _sent(stack)[-1] == ('SELL', 140.0, 'MKT', None, _reference_as_it_was_built(LONG, intent))
        row = submissions(_events(stack.trader))[-1]
        assert (row.strategy_name, row.quantity, row.metadata.get('exit_class')) == (
            _owner_as_stamped(LONG, intent), 140.0, True)
        # the entry that spent the budget is stamped with that same name
        assert [row.strategy_name for row in opening_submissions(_events(stack.trader))] == [
            _owner_as_stamped(LONG, intent)]
        assert len(stack.broker.sent) == 2
    finally:
        stack.close()


# --------------------------------------------------------------------------
# Where the rule is called, read from the source
# --------------------------------------------------------------------------

def _method(relative, class_name, name):
    for node in ast.walk(ast.parse((REPO / relative).read_text())):
        if isinstance(node, ast.ClassDef) and node.name == class_name:
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and item.name == name:
                    return item
    raise AssertionError(f'{class_name}.{name} not found')


def test_the_reservation_builds_the_reference_with_the_one_expression():
    """``reserve_broker_order`` assigns the order's reference once, and from
    ``order_reference.broker_reference(order.orderRef, intent_id)``: the gate
    cannot cut as the reservation does if the reservation cuts for itself."""
    function = _method('trader/trading/trading_runtime.py', 'Trader', 'reserve_broker_order')
    assigned = [node for node in ast.walk(function) if isinstance(node, ast.Assign)
                and any(isinstance(target, ast.Attribute) and target.attr == 'orderRef' for target in node.targets)]
    assert [ast.unparse(node.value) for node in assigned] == [
        'order_reference.broker_reference(order.orderRef, intent_id)']
    assert not [node for node in ast.walk(function)
                if isinstance(node, ast.Attribute) and node.attr in ('encode', 'decode')]


def test_building_a_reference_adds_no_self_check_to_the_path_of_an_exit():
    """``Trader.reserve_broker_order`` builds the reference of EVERY order it
    reserves - a close and a protective stop as well as an opening - and until
    this unit it did so with five inline statements that could not fail for
    an order ``prepare_broker_order`` had passed. A runtime contract (a
    ``@deal`` decorator) on the function those statements became would be a
    self-check on the path of every exit: one that fails refuses the
    placement (tests/test_self_checks_on_the_order_path.py).

    Restated by unit W3 with the owner's answer of 2026-12-16 ("guarded and
    counted"), as this test said a later unit would: the contracts this unit's
    brief asked for exist now, on two forms of their own
    (``checked_broker_reference``, ``checked_stamped_owner``), asked only where
    an OPENING is counted and only in the guarded form (entered in that file's
    reviewed list; tests/test_self_checks_guarded_and_counted.py). What this
    test still holds: the functions the reservation and every other caller
    reach - ``broker_reference``, ``stamped_owner``, ``order_owner``,
    ``split_order_reference`` - are decorated with nothing."""
    tree = ast.parse((REPO / 'trader/trading/order_reference.py').read_text())
    decorated = {node.name: [ast.unparse(decorator) for decorator in node.decorator_list]
                 for node in ast.walk(tree) if isinstance(node, ast.FunctionDef) and node.decorator_list}
    assert set(decorated) == {'checked_broker_reference', 'checked_stamped_owner'}
    plain = {node.name for node in tree.body if isinstance(node, ast.FunctionDef)} - set(decorated)
    assert {'broker_reference', 'stamped_owner', 'order_owner', 'split_order_reference'} <= plain
