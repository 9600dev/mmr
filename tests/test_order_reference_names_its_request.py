"""An order's reference always names its request (BUG-191).

Every order MMR sends carries the id of the request it belongs to at the end
of its broker reference, after the marker ``|mmr:``
(``Trader.reserve_broker_order``). The reservation made for the order, and
the tracker's record of what the broker says about it, are joined by that id:
it is how a reservation is netted against its own working order and retired
when the order ends.

A label that already ENDS in the bare marker - ``'strat|mmr:'`` - got no id.
It passed the check for a foreign reference (nothing follows its last marker,
which reads as "no foreign id") and was then left alone because it "already
holds the marker". The order went out under ``'strat|mmr:'``, and the service
could not match it to its own reservation. Measured on both order paths:

    held 1,500; SELL 500 LIMIT under 'strat|mmr:' working;
    the operator's SELL 1000 MARKET went out for 500 (the working order AND
    its unmatched reservation were both counted against the position);
    after both filled, 500 shares were still held and the close of them was
    'DEFERRED ... 500 by unconfirmed earlier sends' until an operator settled
    the reservation by hand.

Under the plain label ``'strat'`` SELL 1000 goes out whole and nothing is
left. No MMR command sends such a label; an RPC peer can, and so can an SDK
caller through a proposal's metadata or a strategy given such a name.

Now: when nothing follows the label's last marker, the request id is appended
there, inside the 255 bytes a broker reference may have, like any other. The
order itself - instrument, side, size, price, type - is what it was.

What is NOT changed and is held here as controls: a label that carries its
own request id is sent as written; a label that names another request is
refused; the owner a label is counted under for the rate limit
(``order_owner``) is the same before and after; a request id may not contain
the marker.

The real Trader, executioner, reduction coordinator, journals and RPC layer
run throughout; only the broker is a fake (``staged_broker``: it records the
reference as it crossed the adapter).
"""
from __future__ import annotations

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import Order

import staged_broker
from in_memory_journal_world import desk, stock
from staged_broker import staged_stack
from trader.trading.order_reference import order_owner, split_order_reference
from trader.trading.trading_runtime import _CURRENT_INTENT, _CURRENT_JOURNAL

PATHS = ['expressive', 'simple']
BARE = 'strat|mmr:'                       # the label of the finding
INTENT = 'the-request'


async def _reference_for(label, intent=INTENT, *, is_exit=True):
    """``Trader.reserve_broker_order`` asked directly, for a new order under
    ``label`` and the request ``intent``: the reference the order leaves with,
    and the reservation the durable journal holds for it."""
    with desk({100: 100}) as d:
        server = d.server
        journal = server.server_order_journal()
        journal.claim(intent, 'payload', server.ib_account)
        order = Order(action='SELL', totalQuantity=10, orderType='MKT', account=server.ib_account, orderRef=label)
        intent_token, journal_token = _CURRENT_INTENT.set(intent), _CURRENT_JOURNAL.set(journal)
        try:
            await server.reserve_broker_order(order, is_exit=is_exit, contract=stock())
        finally:
            _CURRENT_JOURNAL.reset(journal_token)
            _CURRENT_INTENT.reset(intent_token)
        return order.orderRef, journal.list_reservations(None, True)


# ===========================================================================
# The rule, asked of the reservation directly
# ===========================================================================

NOTHING_AFTER_THE_LAST_MARKER = [
    # label, the reference the order is sent under
    ('strat|mmr:', 'strat|mmr:the-request'),
    ('|mmr:', '|mmr:the-request'),                          # no owner at all
    (' strat |mmr:', ' strat |mmr:the-request'),            # the owner part is kept as written
    ('a|mmr:b|mmr:', 'a|mmr:b|mmr:the-request'),            # only the LAST marker is the one that is bare
    ('two words|mmr:', 'two words|mmr:the-request'),
]
AS_BEFORE = [
    ('strat', 'strat|mmr:the-request'),
    ('', '|mmr:the-request'),
    (' strat ', ' strat |mmr:the-request'),
    ('strat|mmr:the-request', 'strat|mmr:the-request'),     # names its own request: sent as written
    ('a|mmr:b|mmr:the-request', 'a|mmr:b|mmr:the-request'),
    ('strat|mmr', 'strat|mmr|mmr:the-request'),             # not the marker
]


@pytest.mark.asyncio
@pytest.mark.parametrize(('label', 'reference'), NOTHING_AFTER_THE_LAST_MARKER, ids=[row[0] for row in
                                                                                    NOTHING_AFTER_THE_LAST_MARKER])
async def test_a_label_with_nothing_after_its_last_marker_gets_the_request_id(label, reference):
    sent_under, reservations = await _reference_for(label)

    assert sent_under == reference
    assert split_order_reference(sent_under)[1] == INTENT, 'the reference does not name its request'
    # ... which is the id its reservation is recorded under
    assert [(row['intent_id'], row.get('broker_reference') or row['intent_id']) for row in reservations] == [
        (INTENT, INTENT)]
    assert order_owner(sent_under) == order_owner(label), 'the owner the gate counts under moved'


@pytest.mark.asyncio
@pytest.mark.parametrize(('label', 'reference'), AS_BEFORE, ids=[repr(row[0]) for row in AS_BEFORE])
async def test_every_other_label_is_sent_under_the_reference_it_always_was(label, reference):
    sent_under, _ = await _reference_for(label)

    assert sent_under == reference
    assert order_owner(sent_under) == order_owner(label)


@pytest.mark.asyncio
@pytest.mark.parametrize('label', ['strat|mmr:someone-else', 'strat|mmr: ', 'strat|mmr:the-request|mmr:other'])
async def test_a_label_that_names_another_request_is_refused_as_it_was(label):
    with pytest.raises(ValueError, match='foreign broker reference'):
        await _reference_for(label)


@pytest.mark.asyncio
@pytest.mark.parametrize('is_exit', [True, False], ids=['an-exit', 'an-opening'])
async def test_the_request_id_is_appended_for_an_exit_and_for_an_opening_alike(is_exit):
    sent_under, reservations = await _reference_for(BARE, is_exit=is_exit)

    assert sent_under == 'strat|mmr:the-request'
    assert [row['is_exit'] for row in reservations] == [int(is_exit)]


@pytest.mark.asyncio
@pytest.mark.parametrize('owner', ['x' * 300, 'é' * 200, 'x' * 239, 'x' * 240, 'x' * 250, '日本' * 90],
                         ids=['300-bytes', '400-bytes-of-two', '239', '240', '250', '540-bytes-of-three'])
async def test_a_long_label_that_ends_in_the_bare_marker_fits_the_broker_reference_like_any_other(owner):
    """255 bytes is what a reference may have. A plain label too long for it
    is cut to make room for the request id; so is one ending in the bare
    marker - to the very same reference."""
    bare, _ = await _reference_for(owner + '|mmr:')
    plain, _ = await _reference_for(owner)

    assert bare == plain
    assert len(bare.encode()) <= 255 and bare.endswith('|mmr:the-request')
    assert owner.startswith(bare[:-len('|mmr:the-request')])


@pytest.mark.asyncio
async def test_the_longest_request_id_still_fits_behind_a_bare_marker():
    intent = 'r' * 160                                      # the longest id a request may have
    sent_under, _ = await _reference_for('x' * 300 + '|mmr:', intent)

    assert len(sent_under.encode()) == 255 and split_order_reference(sent_under) == ('x' * 90, intent)


def test_any_label_the_reservation_accepts_leaves_with_its_request_id_and_its_owner():
    """Over generated labels - an owner part, then nothing, a bare marker, or
    a marker with the request's own id, in any number - the two statements of
    this file: the reference names the request, and the owner is the label's."""
    from in_memory_journal_world import run

    owners = st.text(alphabet=st.sampled_from(list('ab _.-é|:m')), max_size=12)
    tails = st.lists(st.sampled_from(['|mmr:', f'|mmr:{INTENT}']), max_size=3).map(''.join)

    @settings(max_examples=60, deadline=None, derandomize=True, database=None,
              suppress_health_check=list(HealthCheck))
    @given(owner=owners, tail=tails)
    def labels(owner, tail):
        label = owner + tail
        if split_order_reference(label)[1] not in ('', INTENT):
            return                                           # refused: a foreign reference
        sent_under, _ = run(lambda: _reference_for(label))
        assert split_order_reference(sent_under)[1] == INTENT, (label, sent_under)
        assert order_owner(sent_under) == order_owner(label), (label, sent_under)
        assert sent_under.startswith(label), (label, sent_under)

    labels()


# ===========================================================================
# Through the stack, on both order paths
# ===========================================================================

async def _ask(stack, path, action, quantity, *, limit, label, intent, contract=None):
    """One order through ``path`` at the RPC handler. ``limit=None`` is a market order."""
    contract = contract or staged_broker.audit()
    if path == 'expressive':
        spec = {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}
        return await stack.api.place_expressive_order(
            contract, action, quantity, spec, algo_name=label, client_intent_id=intent)
    return await stack.api.place_order_simple(
        contract, action, equity_amount=None, quantity=quantity, limit_price=limit,
        market_order=limit is None, algo_name=label, client_intent_id=intent)


def _order(sent):
    """The order itself: instrument, side, size, type, price."""
    return (sent.con_id, sent.action, sent.quantity, sent.order_type, sent.limit_price, sent.aux_price, sent.tif)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('action', 'held'), [('SELL', 1500), ('BUY', 0)], ids=['an-exit', 'an-opening'])
async def test_an_order_under_a_label_ending_in_the_bare_marker_reaches_the_broker_with_its_request_id(
        tmp_path, path, action, held):
    (tmp_path / 'bare').mkdir()
    (tmp_path / 'plain').mkdir()
    stack = staged_stack(tmp_path / 'bare', held=held, other_held=50, gate=True)      # an opening meets the gate
    control = staged_stack(tmp_path / 'plain', held=held, other_held=50, gate=True)
    try:
        result = await _ask(stack, path, action, 500, limit=10.5 if action == 'SELL' else 9.5, label=BARE,
                            intent=INTENT)
        plain = await _ask(control, path, action, 500, limit=10.5 if action == 'SELL' else 9.5, label='strat',
                           intent=INTENT)

        assert result.is_success(), result.error
        assert plain.is_success(), plain.error
        assert [sent.order_ref for sent in stack.broker.sent] == ['strat|mmr:the-request']
        assert [sent.intent for sent in stack.broker.sent] == [INTENT]
        # The order itself is the one the plain label sends, field for field.
        assert stack.broker.sent == control.broker.sent
        assert [_order(sent) for sent in stack.broker.sent] == [
            (100, action, 500.0, 'LMT', 10.5 if action == 'SELL' else 9.5, None, stack.broker.sent[0].tif)]
    finally:
        stack.close()
        control.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_next_exit_is_not_cut_down_by_an_order_working_under_such_a_label(tmp_path, path):
    """Held 1,500; SELL 500 LIMIT under the label is working. The operator's
    SELL 1000 MARKET is the rest of the position: it went out for 500, because
    the working order was counted once as an order and once more as a
    reservation nothing could match to it."""
    stack = staged_stack(tmp_path, held=1500, other_held=50)
    try:
        first = await _ask(stack, path, 'SELL', 500, limit=10.5, label=BARE, intent='first')
        rest = await _ask(stack, path, 'SELL', 1000, limit=None, label='', intent='second')

        assert first.is_success(), first.error
        assert rest.is_success(), rest.error
        assert [(sent.action, sent.quantity, sent.order_type) for sent in stack.broker.sent] == [
            ('SELL', 500.0, 'LMT'), ('SELL', 1000.0, 'MKT')]
        assert stack.broker.cancels == []
        blocking = {row['intent_id']: (row['blocking'], row['reserved_quantity'])
                    for row in await stack.api.list_order_reservations()}
        assert blocking == {'first': (False, 0.0), 'second': (False, 0.0)}, (
            'a reservation holds shares beyond its own working order')
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_after_it_fills_nothing_is_left_reserved_and_a_close_of_the_remainder_is_placed(tmp_path, path):
    """Held 2,000. SELL 500 LIMIT under the label and the operator's SELL
    1000 MARKET both fill: 500 are left. The reservation of the first order
    was never retired, and the close of those 500 was 'DEFERRED ... 500 by
    unconfirmed earlier sends' until an operator settled it by hand."""
    stack = staged_stack(tmp_path, held=2000, other_held=50)
    try:
        first = await _ask(stack, path, 'SELL', 500, limit=10.5, label=BARE, intent='first')
        second = await _ask(stack, path, 'SELL', 1000, limit=None, label='', intent='second')
        assert first.is_success() and second.is_success(), (first.error, second.error)
        for sent in list(stack.broker.sent):
            stack.broker.fill(sent.order_id)
        assert stack.broker.held(staged_broker.audit()) == 500.0

        listed = {row['intent_id']: row for row in await stack.api.list_order_reservations(include_settled=True)}
        assert not listed['first']['blocking'], listed['first']['note']
        assert listed['first']['observation'] is not None, 'the service cannot see its own order'

        close = await _ask(stack, path, 'SELL', 500, limit=None, label='', intent='the-close')

        assert close.is_success(), close.error
        assert [(sent.action, sent.quantity, sent.order_type) for sent in stack.broker.sent] == [
            ('SELL', 500.0, 'LMT'), ('SELL', 1000.0, 'MKT'), ('SELL', 500.0, 'MKT')]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_stop_placed_through_the_protective_path_under_such_a_label_carries_its_request_id_too(tmp_path):
    stack = staged_stack(tmp_path, held=1500, other_held=50)
    try:
        stop = await stack.api.place_standalone_order(
            staged_broker.audit(), 'SELL', 1500, 'STP', aux_price=8.25, order_ref=BARE, client_intent_id='the-stop')

        assert stop.is_success(), stop.error
        assert [(sent.order_type, sent.action, sent.quantity, sent.aux_price, sent.order_ref)
                for sent in stack.broker.sent] == [('STP', 'SELL', 1500.0, 8.25, 'strat|mmr:the-stop')]
        # ... so the stop is known as the reservation's own order: it holds the
        # position once, not twice.
        blocking = [(row['intent_id'], row['blocking'], row['observation'] is not None)
                    for row in await stack.api.list_order_reservations()]
        assert blocking == [('the-stop', False, True)]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_request_id_that_contains_the_marker_is_still_refused(tmp_path, path):
    """The other side of the rule: a label may hold the marker, an id may not."""
    stack = staged_stack(tmp_path, held=1500, other_held=50)
    try:
        refused = await _ask(stack, path, 'SELL', 500, limit=10.5, label='strat', intent='a|mmr:b')

        assert not refused.is_success()
        assert stack.broker.sent == []
        assert stack.trader.server_order_journal().reservations(stack.trader.ib_account) == []
    finally:
        stack.close()
