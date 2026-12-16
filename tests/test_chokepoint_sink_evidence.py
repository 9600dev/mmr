"""What the placement chokepoint accepts as authorization, at the REAL sink.

``TradeExecutioner.subscribe_place_order_direct`` is the one function that
hands an order to the broker adapter. The token's type only proves that
somebody called ``mint_approved_order``; the EVIDENCE that a gate approved an
opening order is demanded where the token is spent (executioner.py, "Spend-time
authorization check"). These tests characterize that check on the real stack:
the review harness's Trader (real executioner, real ``opening_restore_error``,
real ``margin_checks``, real risk gate, real lifecycle tracker) with only the
IB adapter replaced.

They pass on the code as it stood at bb94882 and are the before/after net for
moving the evidence rule into ``trader/trading/gate_evidence.py``: this file
must pass, unedited, on the code before that extraction and after it (every
revision of the file is run against both).

What is pinned
  * an opening token is sent iff its record is non-empty and holds no check
    whose state is ``fail`` or ``unevaluable`` (a table, and a differential
    property against the rule exactly as it was written inline);
  * the refusal names every disqualifying check, in sorted order;
  * an exit token is sent whatever its record says;
  * the restore marker refuses an opening at the sink ITSELF (it is also
    refused upstream, in ``Trader.margin_checks``, which is what every other
    test of the marker observes);
  * on both order paths a margin refusal stops the order BEFORE the sink, and
    with that refusal lost the sink refuses the token the path then mints. Two
    layers, each shown to hold without the other.

The opening token is the one the order paths mint
  Both paths mint every OPENING entry as ``is_exit=False`` WITH
  ``exit_reason=POSITION_CLASSIFIED`` (the reason names the rule that
  classified the order, whichever way it answered; pinned in section 6). A
  token that states no reason is one no order path produces. The first
  revision of this file spent only that kind, and a sink that skipped the
  restore marker and the evidence rule for any token that states a reason -
  i.e. for every opening order production sends - passed all of it. So every
  opening-token test here runs under each reason a token can state, and the
  two-layer tests run the real order path up to and including its own mint.
  An opening token is also SENT as an opening whatever reason it states: its
  submission is recorded without the exit-class stamp, which is what the
  order-rate and turnover budgets count.

Fixtures are deliberately not unit: two instruments (a stock and an option
with multiplier 100), a long and a short position, limit, market and stop
orders, fractional quantities, records with several dimensions.
"""
import asyncio
import dataclasses
from unittest.mock import AsyncMock

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st
from ib_async import Option

from review.test_review_order_contract import _coordinated_trader, _stock, _trader
from trader.common.ib_compat import new_limit_order, new_market_order, new_stop_order
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.approved_order import ExitReason, mint_approved_order
from trader.trading.risk_gate import RiskGate, RiskLimits


# The record the real APPROVE branch mints today (see
# test_an_approved_open_reaches_the_sink_with_the_gates_own_record below).
_REAL_RECORD = {'max_open_orders': 'pass', 'daily_loss': 'pass', 'concentration': 'pass',
                'order_rate': 'pass', 'leverage': 'pass', 'margin_cushion': 'pass'}

_REFUSAL = ('placement refused: exposure-increasing order reached the IB chokepoint with {why}. '
            'Only the APPROVE branch of the risk gate may place an opening order.')
_NO_RECORD = _REFUSAL.format(why='no gate record (checks was empty)')
_RESTORE_REFUSAL = ('broker reconciliation is required after database restore; new exposure is disabled '
                    '(review `mmr restore-ack --status`, `mmr orders` and `mmr trades`, '
                    'then `mmr restore-ack --reason "..." --attest`)')

# Everything a token can say about WHY it would be an exit. The first is what
# both order paths state on every entry they mint, opening entries included.
_REASONS = [ExitReason.POSITION_CLASSIFIED, ExitReason.PROTECTIVE_CHILD,
            ExitReason.VALIDATED_STANDALONE, None]


def _stating(reason):
    """Parametrize id for the reason an OPENING token states."""
    return f'stating-{reason.value}' if reason else 'stating-no-reason'


def _named(*names):
    return _REFUSAL.format(why=f'failed or unevaluable checks {sorted(names)}')


def _option():
    return Option('AUDIT', '20271217', 12.5, 'C', 'SMART', multiplier='100', currency='USD', conId=200)


def _opening_orders(account):
    """Opening orders of three types on two instruments (never unit sized)."""
    return [
        (_stock(), new_limit_order('BUY', 7, 9.5, account=account, tif='DAY', orderRef='orb_review')),
        (_stock(), new_market_order('SELL', 2.5, account=account, tif='DAY', orderRef='global')),
        (_option(), new_limit_order('BUY', 3, 1.25, account=account, tif='GTC', orderRef='proposal')),
    ]


async def _spend(trader, token):
    """Hand ``token`` to the real sink. Returns (orders sent by this call, error or None)."""
    sent_before = len(trader.placed)
    calls_before = trader.client.subscribe_place_order.await_count
    observable = await trader.executioner.subscribe_place_order_direct(token)
    errors, receipts = [], []
    observable.subscribe(on_next=receipts.append, on_error=errors.append)
    sent = trader.placed[sent_before:]
    assert trader.client.subscribe_place_order.await_count - calls_before == len(sent)
    assert len(receipts) == len(sent), 'a receipt without a send (or the reverse)'
    assert len(errors) + len(sent) == 1, 'the sink answers with exactly one of: a receipt, a refusal'
    return sent, (errors[0] if errors else None)


@pytest.fixture
def harness():
    """Review-harness traders, closed afterwards (each owns a tracker thread)."""
    made = []

    def make(**kwargs):
        trader = _trader(**kwargs)
        made.append(trader)
        return trader

    yield make
    for trader in made:
        trader.order_tracker.close(timeout=1)


def _close_coordinated(trader):
    trader.order_tracker.close(timeout=1)
    journal = getattr(trader, '_server_order_journal', None)
    if journal is not None:
        journal.journal.close()


@pytest.fixture
def gated(tmp_path):
    """A coordinated trader (durable journals beside its database, a broker
    book that reports working orders, holding 100) with the real risk gate,
    and the path its restore marker would have. No marker is written."""
    trader = _coordinated_trader(tmp_path)
    trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
    yield trader, tmp_path / 'BROKER_RECONCILIATION_REQUIRED.json'
    _close_coordinated(trader)


@pytest.fixture
def restored(tmp_path):
    """A coordinated trader whose database directory carries the restore marker."""
    trader = _coordinated_trader(tmp_path)
    marker = tmp_path / 'BROKER_RECONCILIATION_REQUIRED.json'
    marker.write_text('{}')
    yield trader, marker
    _close_coordinated(trader)


# ---------------------------------------------------------------------------
# 1. Opening tokens: the record decides, whatever reason the token states
# ---------------------------------------------------------------------------

_REFUSED_RECORDS = [
    # (record, exact refusal)
    ({}, _NO_RECORD),
    (None, _NO_RECORD),                                  # mint stores {} for None
    ({'daily_loss': 'fail'}, _named('daily_loss')),
    ({'daily_loss': 'fail:limit 500 breached at -612.40'}, _named('daily_loss')),
    # 'unevaluable' is the half no test spent at the real sink before this file:
    # a check whose INPUT could not be read disqualifies exactly like a failed one.
    ({'concentration': 'unevaluable:position-value'}, _named('concentration')),
    ({'leverage': 'unevaluable:margin-data'}, _named('leverage')),
    ({'broker_reconciliation': 'unevaluable:restored-state'}, _named('broker_reconciliation')),
    ({'execution_journal': 'unevaluable'}, _named('execution_journal')),          # bare state, no detail
    # one bad dimension among good ones, in any position
    ({**_REAL_RECORD, 'leverage': 'unevaluable:margin-data'}, _named('leverage')),
    ({**_REAL_RECORD, 'concentration': 'fail'}, _named('concentration')),
    ({'max_open_orders': 'fail', **{k: v for k, v in _REAL_RECORD.items() if k != 'max_open_orders'}},
     _named('max_open_orders')),
    # several: every one is named, sorted
    ({'order_rate': 'fail:x', 'concentration': 'pass', 'daily_loss': 'unevaluable'},
     _named('daily_loss', 'order_rate')),
    ({'z': 'unevaluable:b', 'a': 'unevaluable:a', 'm': 'fail'}, _named('a', 'm', 'z')),
    # only the FIRST colon separates state from detail
    ({'turnover': 'fail:cap:per-strategy:orb'}, _named('turnover')),
    ({'turnover': 'unevaluable:'}, _named('turnover')),
]

_SENT_RECORDS = [
    _REAL_RECORD,
    {'concentration': 'pass'},                                         # a partial record is enough today
    {'leverage': 'skipped:forex-cash', 'margin_cushion': 'skipped:forex-cash'},   # does-not-apply is not a refusal
    {**_REAL_RECORD, 'turnover': 'skipped:cap-off', 'turnover_strategy': 'skipped:cap-off'},
    # TODAY's rule is a denylist on the exact states 'fail' and 'unevaluable'.
    # Everything below is sent; the stricter rule (an allowlist) is the owner's
    # decision and is stated as a strict xfail in tests/invariants/test_gate_evidence.py.
    {'concentration': 'FAIL'},
    {'concentration': 'failed'},
    {'concentration': ' fail'},
    {'concentration': 'fail '},
    {'concentration': 'unevaluableX'},
    {'concentration': 'error:gate crashed'},
    {'concentration': 'refused'},
    {'concentration': None},
    {'concentration': ''},
    {'unrelated': 'pass'},
    {'pass': 'fail-safe'},                 # 'fail' is a state only when it is the WHOLE text before ':'
    {'note': 'skipped:fail'},              # ... and never when it appears after the colon
    {'note': 'pass:unevaluable'},
]


@pytest.mark.asyncio
@pytest.mark.parametrize('reason', _REASONS, ids=_stating)
@pytest.mark.parametrize('record, refusal', _REFUSED_RECORDS, ids=[repr(r)[:60] for r, _ in _REFUSED_RECORDS])
async def test_opening_token_without_passing_evidence_is_not_sent(harness, record, refusal, reason):
    trader = harness()
    for contract, order in _opening_orders(trader.ib_account):
        sent, error = await _spend(trader, mint_approved_order(
            contract, order, is_exit=False, checks=record, exit_reason=reason))
        assert sent == [], f'{order.action} {order.totalQuantity} {contract.secType} reached the broker'
        assert type(error) is ValueError and str(error) == refusal
    assert trader.placed == [] and trader.client.subscribe_place_order.await_count == 0
    trader.client.ib.cancelOrder.assert_not_called()
    assert trader.event_store.events == [], 'a refused opening wrote a submission to the audit trail'


@pytest.mark.asyncio
@pytest.mark.parametrize('reason', _REASONS, ids=_stating)
@pytest.mark.parametrize('record', _SENT_RECORDS, ids=[repr(r)[:60] for r in _SENT_RECORDS])
async def test_opening_token_with_a_record_that_holds_no_failed_or_unevaluable_check_is_sent(
        harness, record, reason):
    trader = harness()
    for index, (contract, order) in enumerate(_opening_orders(trader.ib_account)):
        sent, error = await _spend(trader, mint_approved_order(
            contract, order, is_exit=False, checks=record, exit_reason=reason))
        assert error is None
        (trade,) = sent
        assert trade.order is order and trade.contract.conId == contract.conId
        assert len(trader.placed) == index + 1
    # ... and it is sent AS AN OPENING, whatever reason it states. Each
    # submission is recorded without the exit-class stamp (stamped submissions
    # are left out of the order-rate and turnover budgets), nothing else is
    # written (a sink that read the reason as an exit claim records a stale
    # claim against the flat position), and no working order is touched.
    events = trader.event_store.events
    assert [event.event_type for event in events] == [EventType.ORDER_SUBMITTED] * 3
    assert [event.metadata.get('exit_class') for event in events] == [None] * 3
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('reason', _REASONS, ids=_stating)
async def test_an_opening_token_is_never_coordinated_as_a_reduction(gated, reason):
    """Coordination against the working orders on the same side is for exits:
    it clamps, defers, and cancels the caller's own orders so that reductions
    never exceed the position. An opening order that adds to a long beside its
    owner's working order on that side is none of that. With 100 held, a BUY 60
    working and a BUY 70 behind it (130 on the buy side: more than the position,
    which is where a reduction would be clamped or its sibling cancelled), both
    go out whole and nothing is cancelled, whatever reason the tokens state."""
    trader, _marker = gated               # holds 100, no marker
    quantities = []
    for quantity in (60, 70):
        order = new_limit_order('BUY', quantity, 9.5, account=trader.ib_account, tif='DAY', orderRef='orb_review')
        sent, error = await _spend(trader, mint_approved_order(
            _stock(), order, is_exit=False, checks=dict(_REAL_RECORD), exit_reason=reason))
        assert error is None, f'an opening BUY {quantity} was refused: {error}'
        quantities += [float(trade.order.totalQuantity) for trade in sent]
    assert quantities == [60.0, 70.0]
    assert [trade.orderStatus.status for trade in trader.placed] == ['Submitted', 'Submitted']
    trader.client.ib.cancelOrder.assert_not_called()


# ---------------------------------------------------------------------------
# 2. Exit tokens: the record never decides
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('reason', _REASONS, ids=lambda r: r.value if r else 'unattributed')
@pytest.mark.parametrize('held, action', [(40, 'SELL'), (-40, 'BUY')])
async def test_exit_token_is_sent_whatever_its_record_says(harness, held, action, reason):
    """Every record that refuses an opening, on a long and on a short position,
    under each exit reason: the reduction goes out, unchanged."""
    for record, _refusal in _REFUSED_RECORDS:
        trader = harness(held=held)
        order = new_stop_order(action, 12.5, 8.25, account=trader.ib_account, tif='GTC', orderRef='orb_review')
        sent, error = await _spend(trader, mint_approved_order(
            _stock(), order, is_exit=True, checks=record, exit_reason=reason))
        assert error is None, f'an exit was refused for its record {record!r}: {error}'
        (trade,) = sent
        assert (trade.order.action, float(trade.order.totalQuantity), trade.order.orderType) == (action, 12.5, 'STP')


# ---------------------------------------------------------------------------
# 3. The rule as it was written inline, over generated records
# ---------------------------------------------------------------------------

def _refusal_as_written_at_a46ee8a(checks):
    """executioner.py:530-549 at bb94882, verbatim, as the oracle.

    Kept here so that the extraction is judged against the text it replaced,
    not against itself.
    """
    recorded = checks or {}
    failed = sorted(k for k, v in recorded.items()
                    if str(v).split(':', 1)[0] in ('fail', 'unevaluable'))
    if not recorded or failed:
        why = (f'failed or unevaluable checks {failed}' if failed
               else 'no gate record (checks was empty)')
        return (f'placement refused: exposure-increasing order reached the IB '
                f'chokepoint with {why}. Only the APPROVE branch of the risk '
                f'gate may place an opening order.')
    return None


_STATES = st.sampled_from(['pass', 'fail', 'skipped', 'unevaluable'])
_DETAILS = st.sampled_from(['', ':', ':x', ':forex-cash', ':margin-data', ':a:b', ': fail', ':unevaluable'])
_NEAR_MISSES = st.sampled_from([
    'FAIL', 'Fail', 'failed', 'fails', ' fail', 'fail ', 'fai', 'f', '', 'UNEVALUABLE', 'unevaluable ',
    'unevaluabl', 'not-evaluable', 'error:gate crashed', 'refused', 'pass:fail', 'skipped:unevaluable',
    '\tfail', 'fail\n', 'fail;x', 'unevaluable-x'])
_NON_TEXT = st.sampled_from([None, 0, 1, True, False, 1.5, ('fail',), b'fail'])
_VALUES = st.one_of(
    st.builds(lambda state, detail: state + detail, _STATES, _DETAILS),
    _NEAR_MISSES, st.text(max_size=12), _NON_TEXT)
_NAMES = st.one_of(st.sampled_from(sorted(_REAL_RECORD) + ['turnover', 'broker_reconciliation']),
                   st.text(max_size=8))
_RECORDS = st.one_of(st.none(), st.dictionaries(_NAMES, _VALUES, max_size=6))


@settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(record=_RECORDS, which=st.integers(min_value=0, max_value=2), reason=st.sampled_from(_REASONS))
def test_the_sink_decides_exactly_as_the_inline_rule_did(record, which, reason):
    """Differential: for ALL records, and whatever reason the opening token
    states, the real sink sends an opening order iff the rule as written at
    bb94882 authorises it, and refuses with the same text."""
    expected = _refusal_as_written_at_a46ee8a(record)

    async def run():
        trader = _trader()
        try:
            contract, order = _opening_orders(trader.ib_account)[which]
            sent, error = await _spend(trader, mint_approved_order(
                contract, order, is_exit=False, checks=record, exit_reason=reason))
            return [t.order for t in sent], error, order
        finally:
            trader.order_tracker.close(timeout=1)

    sent, error, order = asyncio.run(run())
    if expected is None:
        assert error is None and sent == [order], f'{record!r} was refused: {error}'
    else:
        assert sent == [], f'{record!r} reached the broker'
        assert type(error) is ValueError and str(error) == expected


class _ItemsOnly:
    """A record-like object that offers truthiness and ``items()`` and nothing
    else of a mapping: no ``values()``, no ``keys()``, no ``len()``. The inline
    rule read a record through exactly those two things, so it judged such an
    object like any other record. No mint site produces one (the record is a
    dict on both order paths)."""
    def __init__(self, entries):
        self._entries = dict(entries)

    def __bool__(self):
        return bool(self._entries)

    def items(self):
        return self._entries.items()

    def __repr__(self):
        return f'_ItemsOnly({self._entries!r})'


class _ItemsOnlyAlwaysTrue:
    """The same without a truth value of its own (no ``__bool__``, no
    ``__len__``): truthy even when empty, so the inline rule read an EMPTY one
    as a record in which nothing failed."""
    def __init__(self, entries):
        self._entries = dict(entries)

    def items(self):
        return self._entries.items()

    def __repr__(self):
        return f'_ItemsOnlyAlwaysTrue({self._entries!r})'


_ITEMS_ONLY_ENTRIES = st.dictionaries(
    st.sampled_from(['leverage', 'daily_loss', 'concentration', 'a', 'b']),
    st.sampled_from(['pass', 'fail', 'unevaluable:margin-data', 'skipped:forex-cash', 'fail:x', 'FAIL']), max_size=4)

_MALFORMED = st.one_of(
    # names that cannot be sorted against each other (the refusal sorts the failing names)
    st.dictionaries(st.one_of(st.integers(min_value=0, max_value=3), st.none(), st.text(max_size=3)),
                    st.sampled_from(['fail', 'unevaluable:x', 'pass']), min_size=2, max_size=4),
    # records that are not mappings at all: truthy ones have no .items(), falsy ones read as "no record"
    st.sampled_from([['fail'], ('pass',), 'pass', 'fail', 7, 1.5, True, object, [], (), '', 0, False, set()]),
    # not a mapping, but everything the rule asks of one
    st.builds(_ItemsOnly, _ITEMS_ONLY_ENTRIES),
    st.builds(_ItemsOnlyAlwaysTrue, _ITEMS_ONLY_ENTRIES),
)


@settings(max_examples=200, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(record=_MALFORMED, reason=st.sampled_from(_REASONS))
# Review of WP-01: these two were judged by the inline rule (sent / refused naming 'a') and raised
# AttributeError out of the extracted one, whose postconditions read the record through .values().
@example(record=_ItemsOnly({'a': 'pass'}), reason=ExitReason.POSITION_CLASSIFIED)
@example(record=_ItemsOnly({'a': 'fail'}), reason=ExitReason.POSITION_CLASSIFIED)
@example(record=_ItemsOnly({'leverage': 'unevaluable:margin-data', 'daily_loss': 'pass'}), reason=None)
@example(record=_ItemsOnly({}), reason=ExitReason.PROTECTIVE_CHILD)
@example(record=_ItemsOnlyAlwaysTrue({}), reason=ExitReason.POSITION_CLASSIFIED)
@example(record=_ItemsOnlyAlwaysTrue({'b': 'fail:x', 'a': 'unevaluable:margin-data'}), reason=None)
def test_the_sink_treats_a_malformed_record_exactly_as_the_inline_rule_did(record, reason):
    """Differential, for records no mint site produces (unsortable names, not a
    mapping, or not a mapping but offering the two things the rule reads): the
    real sink sends, refuses or RAISES exactly as the inline rule did. Nothing
    reaches the broker unless that rule authorised it."""
    try:
        expected = ('answer', _refusal_as_written_at_a46ee8a(record))
    except Exception as ex:           # noqa: BLE001 - the exception type is what is compared
        expected = ('raises', type(ex))

    async def run():
        trader = _trader()
        try:
            contract, order = _opening_orders(trader.ib_account)[0]
            token = mint_approved_order(contract, order, is_exit=False, checks=record, exit_reason=reason)
            try:
                sent, error = await _spend(trader, token)
            except Exception as ex:   # noqa: BLE001
                assert trader.placed == [], 'an order was sent before the sink raised'
                return ('raises', type(ex))
            return ('answer', None if error is None else str(error)), len(sent)
        finally:
            trader.order_tracker.close(timeout=1)

    actual = asyncio.run(run())
    if expected[0] == 'raises':
        assert actual == expected
    else:
        answer, sent = actual
        assert answer == expected and sent == (1 if expected[1] is None else 0)


# ---------------------------------------------------------------------------
# 4. The restore marker, at the sink itself
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_restore_marker_refuses_an_opening_token_at_the_sink(restored):
    """A token minted with a complete passing record never met
    ``Trader.margin_checks`` (the upstream copy of this refusal). The sink
    refuses it on its own, whatever reason the token states; with the marker
    gone the same tokens are sent."""
    trader, marker = restored
    for reason in _REASONS:
        for contract, order in _opening_orders(trader.ib_account):
            sent, error = await _spend(trader, mint_approved_order(
                contract, order, is_exit=False, checks=dict(_REAL_RECORD), exit_reason=reason))
            assert sent == [] and type(error) is ValueError and str(error) == _RESTORE_REFUSAL, reason
    assert trader.placed == []
    marker.unlink()
    for reason in _REASONS:
        contract, order = _opening_orders(trader.ib_account)[0]
        sent, error = await _spend(trader, mint_approved_order(
            contract, order, is_exit=False, checks=dict(_REAL_RECORD), exit_reason=reason))
        assert error is None and [t.order for t in sent] == [order], reason


@pytest.mark.asyncio
async def test_restore_marker_never_refuses_an_exit_token(restored):
    trader, _marker = restored            # holds 100
    order = new_market_order('SELL', 37.5, account=trader.ib_account, tif='DAY', orderRef='global')
    sent, error = await _spend(trader, mint_approved_order(
        _stock(), order, is_exit=True, exit_reason=ExitReason.POSITION_CLASSIFIED))
    assert error is None and [float(t.order.totalQuantity) for t in sent] == [37.5]


@pytest.mark.asyncio
async def test_an_unreadable_restore_marker_refuses_an_opening_token(restored):
    """Fail closed: when the marker's presence cannot be established (here it
    is a symbolic link to itself, so ``stat`` fails with something other than
    "no such file"), an opening is refused and an exit is not."""
    trader, marker = restored
    marker.unlink()
    marker.symlink_to(marker)
    for reason in _REASONS:
        contract, order = _opening_orders(trader.ib_account)[0]
        sent, error = await _spend(trader, mint_approved_order(
            contract, order, is_exit=False, checks=dict(_REAL_RECORD), exit_reason=reason))
        assert sent == [] and type(error) is ValueError, reason
        assert str(error).startswith('broker reconciliation marker cannot be read: ')
    closing = new_market_order('SELL', 5, account=trader.ib_account, tif='DAY', orderRef='global')
    sent, error = await _spend(trader, mint_approved_order(
        _stock(), closing, is_exit=True, exit_reason=ExitReason.VALIDATED_STANDALONE))
    assert error is None and len(sent) == 1


# ---------------------------------------------------------------------------
# 5. Two layers on each order path, each holding alone
# ---------------------------------------------------------------------------

_PATHS = ['direct', 'expressive']


def _watch_sink(trader):
    """Record every token handed to the real sink (which still runs)."""
    tokens = []
    real = trader.executioner.subscribe_place_order_direct

    async def watched(token):
        tokens.append(token)
        return await real(token)

    trader.executioner.subscribe_place_order_direct = watched
    return tokens


async def _open_through(trader, path):
    """An opening BUY 3 through one of the two real order paths."""
    if path == 'direct':
        return await TraderServiceApi(trader).place_order_simple(
            _stock(), 'BUY', equity_amount=None, quantity=3, limit_price=None, market_order=True)
    return await trader.place_expressive_order(_stock(), 'BUY', 3, {'order_type': 'MARKET'})


_MARGIN_FAILURES = [
    # (what the whatIf does, the refusal the operator must see, the check it leaves in the record)
    (dict(side_effect=ConnectionError('unavailable')),
     'margin impact could not be computed (whatIfOrder failed: unavailable) — refusing to open new '
     'exposure without the leverage check (fail-closed; exits are exempt)',
     {'leverage': 'unevaluable:margin-data'}),
    (dict(return_value={}),
     'margin impact came back empty — refusing to open new exposure without the leverage check '
     '(fail-closed; exits are exempt)',
     {'leverage': 'unevaluable:margin-data'}),
    (dict(return_value={'initMarginAfter': 900_000, 'equityWithLoanAfter': 100_000}),
     'post-trade leverage 9.00x exceeds limit 1.00x',
     {'leverage': 'fail'}),
]
_MARGIN_IDS = ['whatif-raises', 'whatif-empty', 'leverage-breach']

# What the risk gate itself records for the order above, every dimension passing.
_GATE_PASSES = {name: state for name, state in _REAL_RECORD.items() if name not in ('leverage', 'margin_cushion')}


@pytest.mark.asyncio
@pytest.mark.parametrize('path', _PATHS)
@pytest.mark.parametrize('whatif, refusal, _left', _MARGIN_FAILURES, ids=_MARGIN_IDS)
async def test_a_margin_refusal_stops_an_open_before_the_sink(harness, path, whatif, refusal, _left):
    """The upstream layer alone: no token is minted, nothing reaches the sink,
    and the answer is the MARGIN refusal (not the sink's backstop wording)."""
    trader = harness()
    trader.check_order_margin = AsyncMock(**whatif)
    tokens = _watch_sink(trader)
    result = await _open_through(trader, path)
    assert not result.is_success()
    assert result.error == refusal
    assert 'placement refused' not in result.error
    assert tokens == [], 'an order whose margin check refused was minted and handed to the sink'
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('path', _PATHS)
@pytest.mark.parametrize('whatif, _refusal, left', _MARGIN_FAILURES, ids=_MARGIN_IDS)
async def test_with_the_margin_refusal_lost_the_sink_alone_stops_the_open(harness, path, whatif, _refusal, left):
    """The backstop alone, on the REAL order path and on the token that path
    mints. The real ``Trader.margin_checks`` runs, refuses, and writes the
    record it writes; the refusal is then LOST on the way (the verdict the
    order path reads back says approved), which is what a deleted or inverted
    `if not margin_result.approved` amounts to. The path goes on through the
    risk gate, mints its own opening token - not an exit, stating
    POSITION_CLASSIFIED, carrying the gate's passes merged with the margin
    record - and hands it to the sink. The sink is now the only thing between
    the order and the broker, and it refuses, naming the check."""
    trader = harness()
    trader.check_order_margin = AsyncMock(**whatif)
    real_margin_checks = trader.margin_checks
    verdicts = []

    async def refusal_lost(contract, order):
        verdict = await real_margin_checks(contract, order)
        verdicts.append(verdict)
        return dataclasses.replace(verdict, approved=True)

    trader.margin_checks = refusal_lost
    tokens = _watch_sink(trader)
    result = await _open_through(trader, path)
    (verdict,) = verdicts
    assert not verdict.approved and verdict.checks == left, 'the upstream layer did refuse'
    (token,) = tokens
    assert token.is_exit is False and token.exit_reason is ExitReason.POSITION_CLASSIFIED
    assert token.checks == {**_GATE_PASSES, **left}
    assert not result.is_success()
    assert result.error == _named('leverage')
    assert trader.placed == [] and trader.client.subscribe_place_order.await_count == 0
    assert trader.event_store.events == [], 'the refused opening wrote a submission to the audit trail'


@pytest.mark.asyncio
@pytest.mark.parametrize('path', _PATHS)
async def test_a_restore_marker_that_appears_after_the_gates_ran_stops_the_open_at_the_sink(gated, path):
    """The sink's own marker check, on the token the order path itself mints.
    The upstream copy of this refusal (``Trader.margin_checks``) runs first and
    finds no marker; the marker is written before the order reaches the sink
    (a database restored while an order sits between its gates and its send).
    Every gate approved and the record is complete and passing: the marker is
    the only reason left to refuse, and the sink is the only place left to do
    it."""
    trader, marker = gated
    real_margin_checks = trader.margin_checks
    verdicts = []

    async def then_the_database_is_restored(contract, order):
        verdict = await real_margin_checks(contract, order)
        verdicts.append(verdict)
        marker.write_text('{}')
        return verdict

    trader.margin_checks = then_the_database_is_restored
    tokens = _watch_sink(trader)
    result = await _open_through(trader, path)
    (verdict,) = verdicts
    assert verdict.approved, 'the upstream layer saw no marker and approved'
    (token,) = tokens
    assert token.is_exit is False and token.exit_reason is ExitReason.POSITION_CLASSIFIED
    assert token.checks == _REAL_RECORD
    assert not result.is_success()
    assert result.error.endswith(_RESTORE_REFUSAL), result.error
    assert trader.placed == [] and trader.client.subscribe_place_order.await_count == 0


# ---------------------------------------------------------------------------
# 6. What the APPROVE branch really mints
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', _PATHS)
async def test_an_approved_open_reaches_the_sink_with_the_gates_own_record(harness, path):
    """Both order paths hand the sink an opening token whose record is the risk
    gate's verdict plus the margin verdict, every dimension passing - and which
    STATES AN EXIT REASON although it is not an exit: the reason says which
    rule classified the order, not what the rule answered. That, not a token
    without a reason, is the opening token every test above has to cover."""
    trader = harness()
    tokens = _watch_sink(trader)
    result = await _open_through(trader, path)
    assert result.is_success(), result.error
    (token,) = tokens
    assert token.is_exit is False
    assert token.exit_reason is ExitReason.POSITION_CLASSIFIED
    assert token.checks == _REAL_RECORD
    (trade,) = trader.placed
    assert trade.order is token.order and (trade.order.action, float(trade.order.totalQuantity)) == ('BUY', 3.0)
