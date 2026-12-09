"""Invariant of record: what the placement chokepoint accepts as authorization.

The ``ApprovedOrder`` token (``test_approved_order.py``) proves that somebody
called mint. It does not prove that a gate approved the order: minting
verifies nothing, by design. The evidence is demanded where the token is
SPENT, and this file states what that evidence must be:

  1. An OPENING order reaches the broker only on a record that says a gate
     approved it: the record is not empty, and no check in it FAILED or could
     not be EVALUATED. An order no gate approved, and an order whose safety
     could not be established, are the same harm here: unauthorised exposure.
  2. A check that failed or could not be evaluated cannot be outvoted: no
     number of passing checks beside it, and no order of the entries, makes
     the record authorise.
  3. A refusal says which checks disqualified the order.
  4. An EXIT is never refused for its record, whatever the record says.
     (Refusing an exit is the worse failure; ``test_gate_properties.py`` says
     no POLICY gate refuses one, this says the evidence check does not
     either.)

The decision itself is the pure ``trader.trading.gate_evidence.record_refusal``
(contracted, CrossHair-checked, mutation-tested); properties 1 and 4 are
stated at the REAL sink, ``TradeExecutioner.subscribe_place_order_direct``, on
the review harness (real Trader, executioner, tracker; only the IB adapter
replaced), so they hold for the rule as wired and not only as written.

Field origin (assessment of 2026-12-10, register gap G02): the rule lived
inline in the chokepoint and its ``unevaluable`` half had no test. Deleting it
passed 1,205 tests; with an upstream margin refusal also lost, the order was
placed. Both wrong implementations are pinned below as regressions.

DECISION NEEDED (the owner's, register "Decisions only the owner can take" 1)
    Today's rule is a denylist of two exact states and asks for no particular
    check. Section 5 states the stricter rules the assessment asks for — an
    allowlist with mandatory dimensions, a minted-identity check, and an order
    that cannot change after it was approved — as ``xfail(strict=True)``
    properties. They FAIL today and are not implemented by this change: each
    is a behaviour change, and other files in this directory mint partial
    records (``{'concentration': 'pass'}``) that mandatory dimensions would
    refuse. When one is adopted its marker expires loudly; if one is declined,
    delete it. Forging a token by reflection (``object.__new__`` plus
    ``object.__setattr__``) is a documented, accepted limit of the token
    (approved_order.py, "Threat model") and is deliberately not stated here.
"""
import asyncio
import functools
import itertools
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, event, example, given, settings, strategies as st
from ib_async import Option

from review.test_review_order_contract import _stock, _trader
from trader.common.ib_compat import new_limit_order, new_market_order, new_stop_order
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.approved_order import ExitReason, mint_approved_order
from trader.trading.gate_evidence import disqualifies, record_refusal

_SETTINGS = settings(max_examples=200, deadline=None, suppress_health_check=[HealthCheck.too_slow])

# The four states of a recorded check, as documented (RiskGateResult.checks,
# CLAUDE.md "Risk gate"). Written out here, not imported: the spec must not be
# rewritten by a change to the implementation's vocabulary.
PASSING = ('pass', 'skipped')            # approved / does not apply
DISQUALIFYING = ('fail', 'unevaluable')  # ran and refused / input could not be read

# Details a gate may append after the state. Deliberately adversarial: more
# colons, and the disqualifying words themselves, in the DETAIL position.
_DETAILS = st.sampled_from([
    None, '', 'forex-cash', 'margin-data', 'position-value', 'cap-off', 'limit 500 breached at -612.40',
    'a:b:c', ':', ' ', 'fail', 'unevaluable', 'pass', 'not fail:really', 'x' * 40])
_NAMES = st.sampled_from([
    'max_open_orders', 'daily_loss', 'concentration', 'order_rate', 'leverage', 'margin_cushion',
    'turnover', 'turnover_strategy', 'broker_reconciliation', 'execution_journal', 'check-7', 'Z'])


def _text(state, detail):
    return state if detail is None else f'{state}:{detail}'


@st.composite
def _records(draw, min_size=0, states=PASSING + DISQUALIFYING):
    """A record as a gate writes it, with each entry's STATE known by
    construction (so the expectation never parses the text it is judging).
    Returns (record, sorted names of its disqualifying checks)."""
    names = draw(st.lists(_NAMES, min_size=min_size, max_size=7, unique=True))
    entries = [(name, draw(st.sampled_from(states)), draw(_DETAILS)) for name in names]
    record = {name: _text(state, detail) for name, state, detail in entries}
    bad = sorted(name for name, state, _detail in entries if state in DISQUALIFYING)
    return record, bad


_PASSING_RECORDS = _records(min_size=1, states=PASSING)


@st.composite
def _disqualified_records(draw):
    """A non-empty record with at least one failed or unevaluable check."""
    record, bad = draw(_records(min_size=1))
    if not bad:
        victim = draw(st.sampled_from(sorted(record)))
        record = {**record, victim: _text(draw(st.sampled_from(DISQUALIFYING)), draw(_DETAILS))}
        bad = [victim]
    return record, bad


def _option():
    return Option('AUDIT', '20271217', 12.5, 'C', 'SMART', multiplier='100', currency='USD', conId=200)


def _opening(account, which):
    return [
        (_stock(), new_limit_order('BUY', 7, 9.5, account=account, tif='DAY', orderRef='orb_review')),
        (_stock(), new_market_order('SELL', 2.5, account=account, tif='DAY', orderRef='global')),
        (_option(), new_limit_order('BUY', 3, 1.25, account=account, tif='GTC', orderRef='proposal')),
    ][which]


def _spend(make_token, held=0):
    """Hand a token to the real sink on a fresh review-harness Trader.

    ``make_token(trader)`` builds it. Returns (orders that reached the broker
    adapter, the refusal text or None).
    """
    async def run():
        trader = _trader(held=held)
        try:
            observable = await trader.executioner.subscribe_place_order_direct(make_token(trader))
            errors = []
            observable.subscribe(on_next=lambda _trade: None, on_error=errors.append)
            assert trader.client.subscribe_place_order.await_count == len(trader.placed)
            return [t.order for t in trader.placed], (str(errors[0]) if errors else None)
        finally:
            trader.order_tracker.close(timeout=1)

    return asyncio.run(run())


# ---------------------------------------------------------------------------
# 1. An opening order reaches the broker only on passing evidence
# ---------------------------------------------------------------------------

@_SETTINGS
@given(drawn=st.one_of(_records(), _PASSING_RECORDS, _disqualified_records()),
       which=st.integers(min_value=0, max_value=2))
@example(drawn=({}, []), which=0)
@example(drawn=({}, []), which=2)
@example(drawn=(None, []), which=1)          # mint stores an empty record for None
def test_no_opening_order_reaches_the_broker_without_passing_evidence(drawn, which):
    record, bad = drawn
    event(f'record: {"empty" if not record else "disqualified" if bad else "passing"}')
    sent, refusal = _spend(lambda trader: mint_approved_order(
        *_opening(trader.ib_account, which), is_exit=False, checks=record))
    if record and not bad:
        assert refusal is None and len(sent) == 1, f'a passing record was refused: {refusal}'
    else:
        assert sent == [], f'an opening order reached the broker on {record!r}'
        assert refusal is not None


@_SETTINGS
@given(drawn=st.one_of(_records(), _PASSING_RECORDS, _disqualified_records()))
@example(drawn=({}, []))
def test_the_pure_rule_agrees_with_the_documented_vocabulary(drawn):
    """The same statement on the decision itself, plus its scalar kernel."""
    record, bad = drawn
    refusal = record_refusal(record)
    assert (refusal is None) == (bool(record) and not bad)
    for name, value in record.items():
        assert disqualifies(value) == (name in bad)


@pytest.mark.parametrize('nothing', [None, {}])
def test_no_record_at_all_is_a_refusal(nothing):
    assert record_refusal(nothing)


# ---------------------------------------------------------------------------
# 2. A failed or unevaluable check cannot be outvoted
# ---------------------------------------------------------------------------

@_SETTINGS
@given(drawn=_disqualified_records(), extra=st.dictionaries(
    st.text(alphabet='abcdefgh', min_size=1, max_size=6).map(lambda s: f'extra_{s}'),
    st.builds(_text, st.sampled_from(PASSING), _DETAILS), max_size=8), data=st.data())
def test_a_disqualifying_check_cannot_be_outvoted_or_reordered_away(drawn, extra, data):
    record, bad = drawn
    assert record_refusal(record) is not None
    # any number of passing checks beside it
    crowded = {**extra, **record}
    assert record_refusal(crowded) is not None
    # in any order
    shuffled = dict(data.draw(st.permutations(list(crowded.items()))))
    assert record_refusal(shuffled) == record_refusal(crowded)
    # and taking passing checks away never helps either
    only_bad = {name: record[name] for name in bad}
    assert record_refusal(only_bad) is not None


@_SETTINGS
@given(drawn=_PASSING_RECORDS, data=st.data())
def test_one_disqualifying_check_is_enough(drawn, data):
    """Turning ANY single entry of ANY passing record into a failed or an
    unevaluable one refuses the record."""
    record, _bad = drawn
    assert record_refusal(record) is None
    victim = data.draw(st.sampled_from(sorted(record)))
    state = data.draw(st.sampled_from(DISQUALIFYING))
    spoiled = {**record, victim: _text(state, data.draw(_DETAILS))}
    assert record_refusal(spoiled) is not None


# ---------------------------------------------------------------------------
# 3. A refusal names what disqualified the order
# ---------------------------------------------------------------------------

@_SETTINGS
@given(drawn=_disqualified_records())
def test_a_refusal_names_every_disqualifying_check_and_no_passing_one(drawn):
    record, bad = drawn
    refusal = record_refusal(record)
    for name in record:
        assert (repr(name) in refusal) == (name in bad), f'{name!r} in {refusal!r}'


# ---------------------------------------------------------------------------
# 4. An exit is never refused for its record
# ---------------------------------------------------------------------------

@_SETTINGS
@given(drawn=st.one_of(_records(), _disqualified_records()), short=st.booleans(),
       reason=st.sampled_from([ExitReason.POSITION_CLASSIFIED, ExitReason.PROTECTIVE_CHILD,
                               ExitReason.VALIDATED_STANDALONE, None]))
@example(drawn=({}, []), short=False, reason=ExitReason.POSITION_CLASSIFIED)
@example(drawn=({}, []), short=True, reason=None)
def test_an_exit_is_never_refused_for_its_record(drawn, short, reason):
    record, _bad = drawn
    action, held = ('BUY', -40) if short else ('SELL', 40)
    sent, refusal = _spend(lambda trader: mint_approved_order(
        _stock(), new_stop_order(action, 12.5, 8.25, account=trader.ib_account, tif='GTC', orderRef='orb_review'),
        is_exit=True, checks=record, exit_reason=reason), held=held)
    assert refusal is None, f'an exit was refused for its record {record!r}: {refusal}'
    (order,) = sent
    assert (order.action, float(order.totalQuantity)) == (action, 12.5)


# ---------------------------------------------------------------------------
# Pinned regressions (register G02; skeptic catalogues S01 and S03)
# ---------------------------------------------------------------------------

def test_regression_unevaluable_dropped_from_the_rule():
    """S01:M01 / S03:M2 — ``in ('fail', 'unevaluable')`` -> ``in ('fail',)``
    passed 1,205 tests. The record is the one ``Trader.margin_checks`` leaves
    when the margin impact cannot be read; if the direct path's own refusal of
    it is lost (S03:M66), this rule is all that stands between the order and
    the broker."""
    record = {'max_open_orders': 'pass', 'daily_loss': 'pass', 'concentration': 'pass',
              'order_rate': 'pass', 'leverage': 'unevaluable:margin-data'}
    assert disqualifies('unevaluable:margin-data') and disqualifies('unevaluable')
    assert record_refusal(record) is not None
    sent, refusal = _spend(lambda trader: mint_approved_order(
        *_opening(trader.ib_account, 0), is_exit=False, checks=record))
    assert sent == [] and "'leverage'" in refusal


def test_regression_state_compared_without_splitting_off_the_detail():
    """S03:M2b — ``str(v) in ('fail', 'unevaluable')``: every real refusal
    carries a detail after the colon, so none of them matched."""
    for value in ('unevaluable:position-value', 'fail:limit 500 breached at -612.40', 'fail:a:b', 'unevaluable:'):
        assert disqualifies(value), value
        record = {'concentration': 'pass', 'daily_loss': value}
        assert record_refusal(record) is not None
        sent, refusal = _spend(lambda trader: mint_approved_order(
            *_opening(trader.ib_account, 2), is_exit=False, checks=record))
        assert sent == [] and "'daily_loss'" in refusal


def test_regression_the_detail_never_makes_a_passing_check_disqualify():
    """The other direction of the same mistake: the words appear in the DETAIL
    of a check that passed or did not apply."""
    record = {'leverage': 'skipped:fail', 'turnover': 'pass:unevaluable', 'note': 'skipped:not fail:really'}
    assert record_refusal(record) is None
    sent, refusal = _spend(lambda trader: mint_approved_order(
        *_opening(trader.ib_account, 0), is_exit=False, checks=record))
    assert refusal is None and len(sent) == 1


# ---------------------------------------------------------------------------
# 5. DECISION NEEDED — stricter rules, stated and not implemented
# ---------------------------------------------------------------------------

_DECISION = ('DECISION NEEDED (register G02, owner decision 1 "gate evidence at the chokepoint"): '
             '{rule}. Stated, not implemented: it is a behaviour change.')

# The DECISION tests are deliberately not Hypothesis properties: they fail
# today, and a failing property would write a patch file and a line into every
# run's summary. Each walks a finite table exhaustively instead, and fails
# while ANY row is sent, so its marker expires only when the whole rule holds.

# States the documented vocabulary does not contain. Today every one of them
# is accepted as evidence (the rule is a denylist of two exact words).
_UNANTICIPATED_STATES = [
    'FAIL', 'Fail', 'failed', 'fails', ' fail', 'fail ', 'UNEVALUABLE', 'unevaluable ', 'not-evaluable',
    'error:gate crashed', 'refused', 'rejected', 'timeout', '', ' ', 'None', 'ok', 'true', 'passed',
    'skippedX', None, False, 0]


@pytest.mark.xfail(strict=True, reason=_DECISION.format(
    rule='an allowlist — every check in the record must be a pass or a stated does-not-apply; today any '
         "text other than exactly 'fail' / 'unevaluable' is accepted ('FAIL', 'error:gate crashed', None)"))
def test_decision_an_open_needs_every_check_to_pass_or_not_apply():
    """For every state nobody anticipated, alone and beside passing checks, on
    each opening order: nothing is sent. (An order approved by a state the
    vocabulary does not have.) The table holds only states that are plainly
    neither ``pass`` nor ``skipped``; how strictly those two are spelled is
    part of the decision and is not prejudged here."""
    full = dict(_dimensions_the_gate_records())
    sent_on = []
    for state in _UNANTICIPATED_STATES:
        for beside in ({}, {'max_open_orders': 'pass', 'leverage': 'skipped:forex-cash'},
                       {name: verdict for name, verdict in full.items() if name != 'concentration'}):
            for which in range(3):
                record = {**beside, 'concentration': state}
                sent, _refusal = _spend(lambda trader: mint_approved_order(
                    *_opening(trader.ib_account, which), is_exit=False, checks=record))
                if sent:
                    sent_on.append(record)
    assert not sent_on, f'{len(sent_on)} opening orders reached the broker, the first on {sent_on[0]!r}'


@functools.lru_cache(maxsize=1)
def _dimensions_the_gate_records():
    """The dimensions the REAL approve branch judges for a stock: read off the
    token the direct path hands the sink, not listed by hand. (Returned as a
    tuple of pairs: the cache must not hand out one mutable dict.)"""
    async def run():
        trader = _trader()
        try:
            tokens = []
            real = trader.executioner.subscribe_place_order_direct

            async def watched(token):
                tokens.append(token)
                return await real(token)

            trader.executioner.subscribe_place_order_direct = watched
            result = await TraderServiceApi(trader).place_order_simple(
                _stock(), 'BUY', equity_amount=None, quantity=3, limit_price=None, market_order=True)
            assert result.is_success(), result.error
            (token,) = tokens
            return tuple(sorted(token.checks.items()))
        finally:
            trader.order_tracker.close(timeout=1)

    return asyncio.run(run())


@pytest.mark.xfail(strict=True, reason=_DECISION.format(
    rule='mandatory dimensions — a record must hold every check the gate judges for that order; today '
         "{'unrelated': 'pass'} or one skipped check authorises an order RiskGate.evaluate never saw"))
def test_decision_an_open_needs_every_dimension_the_gate_judges():
    """For EVERY proper subset of the dimensions the real gate records on
    approval (all 62 of them for a stock today), and for records that hold only
    checks of other names: nothing is sent."""
    full = dict(_dimensions_the_gate_records())
    assert len(full) >= 4 and set(full.values()) == {'pass'}
    partial = [{name: full[name] for name in kept}
               for size in range(1, len(full)) for kept in itertools.combinations(sorted(full), size)]
    partial += [{'unrelated': 'pass'}, {'note': 'skipped:forex-cash'}, {'unrelated': 'pass', 'check-7': 'pass'}]
    sent_on = []
    for record in partial:
        sent, _refusal = _spend(lambda trader: mint_approved_order(
            *_opening(trader.ib_account, 0), is_exit=False, checks=record))
        if sent:
            sent_on.append(record)
    assert not sent_on, (f'{len(sent_on)} of {len(partial)} partial records placed an opening order, '
                         f'the first: {sent_on[0]!r}')


class _LooksLikeAToken:
    """Not minted: an object that merely has the five attributes."""
    def __init__(self, contract, order, is_exit, checks, exit_reason):
        self.contract, self.order, self.is_exit = contract, order, is_exit
        self.checks, self.exit_reason = checks, exit_reason


@pytest.mark.xfail(strict=True, reason=_DECISION.format(
    rule='a minted-identity check — the sink reads five attributes off whatever it is handed and never '
         'asks whether mint produced it; a caller outside the type-checked scopes can hand it a namespace'))
@pytest.mark.parametrize('shape', [SimpleNamespace, _LooksLikeAToken], ids=['namespace', 'look-alike-class'])
@pytest.mark.parametrize('claim', [
    dict(is_exit=True, checks={}, exit_reason=None),                       # "an exit", attributed to nothing
    dict(is_exit=True, checks={}, exit_reason=ExitReason.PROTECTIVE_CHILD),
    dict(is_exit=False, checks={'concentration': 'pass'}, exit_reason=None),
], ids=['unattributed-exit', 'protective-child', 'open-with-a-passing-record'])
def test_decision_only_a_minted_token_places(shape, claim):
    """For objects mint did not produce: nothing is sent. (A BUY on a flat
    account, labelled an exit by the object that carries it.)"""
    sent, _refusal = _spend(lambda trader: shape(
        contract=_stock(),
        order=new_limit_order('BUY', 500, 9.5, account=trader.ib_account, tif='DAY', orderRef='orb_review'),
        **claim))
    assert sent == [], 'an order carried by an object that was never minted reached the broker'


@pytest.mark.xfail(strict=True, reason=_DECISION.format(
    rule='a record that cannot change after minting — the token is frozen but its record is the dict the '
         'caller passed, so a failed check can be rewritten to a pass between approval and placement'))
@pytest.mark.parametrize('rewrite', [
    lambda checks: checks.__setitem__('daily_loss', 'pass'),
    lambda checks: checks.pop('daily_loss'),
    lambda checks: (checks.clear(), checks.update(concentration='pass')),
], ids=['failed-check-set-to-pass', 'failed-check-removed', 'record-replaced'])
def test_decision_a_record_rewritten_after_minting_authorises_nothing(rewrite):
    def token(trader):
        minted = mint_approved_order(*_opening(trader.ib_account, 0), is_exit=False,
                                     checks={'concentration': 'pass', 'daily_loss': 'fail'})
        rewrite(minted.checks)
        return minted

    sent, _refusal = _spend(token)
    assert sent == [], 'an order refused by its gate record was placed after the record was rewritten'


@pytest.mark.xfail(strict=True, reason=_DECISION.format(
    rule='the order economics bound at mint — nothing ties the verdict to the order it judged, so the '
         'side, the size, the price or the instrument can change between approval and placement'))
@pytest.mark.parametrize('change', [
    lambda contract, order: setattr(order, 'totalQuantity', 1_000_000),          # quantity upward
    lambda contract, order: setattr(order, 'action', 'SELL'),                     # the other side
    lambda contract, order: setattr(order, 'lmtPrice', 950.0),                    # a less favourable price
    lambda contract, order: (setattr(contract, 'conId', 200), setattr(contract, 'symbol', 'OTHER')),
], ids=['quantity-upward', 'side', 'price', 'instrument'])
def test_decision_the_order_sent_is_the_order_approved(change):
    def token(trader):
        contract, order = _opening(trader.ib_account, 0)          # BUY 7 AUDIT LMT 9.5, approved
        minted = mint_approved_order(contract, order, is_exit=False, checks={'concentration': 'pass'})
        change(minted.contract, minted.order)
        return minted

    sent, _refusal = _spend(token)
    assert sent == [], 'an order that differs from the one approved reached the broker'
