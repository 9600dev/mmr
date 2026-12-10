"""How the executor files a submission that did not succeed, through the real worker.

The filing decides what happens to the instrument next, so it is a money
decision and not bookkeeping:

* ``REJECTED`` - nothing reached the broker. The key is free again: a later
  BUY may open, a refused close is re-attempted and its stop re-placed.
* ``UNKNOWN`` - something may have reached the broker. The key stays reserved:
  no later open, and for a close no retry and no stop until the trader proves
  the attempt sent nothing.
* ``WAITING`` (closes only) - the trader DEFERRED the exit behind another
  owner's working order: the same request stays pending and is retried.

Filed REJECTED when an order did go out, the next signal buys or sells the same
shares again. Filed UNKNOWN when nothing went out, a holding sits with no exit
and no stop until an operator resolves the intent by hand (2026-11-14).

Every row below drives ``AutoExecutor._process_signal`` (opens and closes) or
the stop placement that follows an opening fill, against the repository's
snapshot-bearing fake SDK, a real ``AutoExecState`` and a real intent journal.
The expected column is written out by hand: it is today's behaviour, pinned
before the classification moved out of ``_submit_intent`` into a pure function
(``trader/trading/submission_outcome.py``), and it must read the same after.

Three things the tables show that no earlier test did:

* the trader's ``not_submitted`` statement decides the filing when the wording
  alone would not (no 'reject' / 'refus' / 'risk gate' in the text);
* a refusal that ALSO carries a transport word is not a refusal;
* a stop is filed by a narrower vocabulary than an open or a close - 'risk
  gate' is not a refusal for it and 'timed out' is not an ambiguity.
"""
import pandas as pd
import pytest

from test_intent_support import CONID, OWNER, FakeResult, SnapshotSDK, TS, build_executor, make_work
from trader.objects import Action

_ABSENT = object()

# A DEFERRED verdict as the trader words it: no refusal word, no transport word.
DEFERRED_SELL = ('DEFERRED: SELL 140 not placed: all 140 held are held back by working reductions '
                 'owned elsewhere [555 (owner proposal)]; that owner must retire them first')
DEFERRED_BUY = 'DEFERRED: BUY 140 not placed: the account order lane is busy with another intent'


def _reply(error, not_submitted=_ABSENT):
    result = FakeResult(ok=False, error=error)
    if not_submitted is not _ABSENT:
        result.not_submitted = not_submitted
    return result


def _raiser(exception):
    def raises(*args, **kwargs):
        raise exception
    return raises


def _failing_approve(sdk, monkeypatch, *, action, reply=None, raises=None, evidence=None):
    """``approve`` fails for orders of ``action`` only; other sides go through."""
    original = sdk.approve

    def approve(pid, **kwargs):
        if sdk.propose_calls[-1]['action'] != action:
            return original(pid)
        sdk.approve_calls.append(pid)
        if evidence is not None:
            # The order DID reach the broker although the reply says otherwise.
            sdk.accepted.append(dict(evidence, clientIntentId=sdk.proposals[pid].metadata['client_intent_id']))
        if raises is not None:
            raise raises
        return reply

    monkeypatch.setattr(sdk, 'approve', approve)


def _failing_propose(sdk, monkeypatch, *, action, raises):
    original = sdk.propose

    def propose(**kwargs):
        if kwargs['action'] != action:
            return original(**kwargs)
        raise raises

    monkeypatch.setattr(sdk, 'propose', propose)


def _decisions(executor):
    return executor.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? ORDER BY created',
        [OWNER], fetch='all')


# ---------------------------------------------------------------------------
# Openings
# ---------------------------------------------------------------------------

# (id, the trader's reply, the trader's not_submitted statement, how the intent is filed)
OPEN_REPLIES = [
    # The wording rule: a refusal word and no transport word.
    ('reject-word', 'order rejected by broker', _ABSENT, 'REJECTED'),
    ('refus-word-any-case', 'Refused: WDS is on the denylist', _ABSENT, 'REJECTED'),
    ('risk-gate-words', 'risk gate: max_position_size_pct exceeded', _ABSENT, 'REJECTED'),
    ('upper-case', 'REFUSED BY RISK GATE', _ABSENT, 'REJECTED'),
    # No refusal word: the wording alone cannot say nothing was sent.
    ('no-keyword', 'post-trade leverage exceeds limit', _ABSENT, 'UNKNOWN'),
    ('no-keyword-quantity', 'No valid quantity', _ABSENT, 'UNKNOWN'),
    ('empty-text', '', _ABSENT, 'UNKNOWN'),
    ('no-error-object', None, _ABSENT, 'UNKNOWN'),
    # ...but the trader's own statement can.
    ('not-submitted-no-keyword', 'post-trade leverage exceeds limit', True, 'REJECTED'),
    ('not-submitted-quantity', 'No valid quantity', True, 'REJECTED'),
    ('not-submitted-false', 'post-trade leverage exceeds limit', False, 'UNKNOWN'),
    ('not-submitted-must-be-true-itself', 'post-trade leverage exceeds limit', 1, 'UNKNOWN'),
    # A refusal that also names a transport failure is not a refusal.
    ('reject-and-connection', 'rejected: connection lost', _ABSENT, 'UNKNOWN'),
    ('reject-and-timeout', 'order rejected after timeout', _ABSENT, 'UNKNOWN'),
    ('reject-and-timed-out', 'request timed out; order rejected?', _ABSENT, 'UNKNOWN'),
    ('reject-and-unknown', 'UNKNOWN: reply lost (rejected upstream)', _ABSENT, 'UNKNOWN'),
    ('transport-word-any-case', 'Order Rejected: TIMEOUT', _ABSENT, 'UNKNOWN'),
    ('transport-only', 'connection reset by peer', _ABSENT, 'UNKNOWN'),
    # ...unless the trader states that nothing was sent.
    ('not-submitted-beats-transport-word', 'rejected: connection lost', True, 'REJECTED'),
    ('not-submitted-beats-unknown-marker', 'UNKNOWN: reply lost', True, 'REJECTED'),
    # An opening the trader DEFERRED was, by contract, never sent.
    ('deferred-bare', DEFERRED_BUY, _ABSENT, 'REJECTED'),
    ('deferred-with-transport-word', 'DEFERRED: BUY not placed (venue connection busy)', _ABSENT, 'REJECTED'),
    ('deferred-behind-server-wrapper', f'REJECTED: intent abc: {DEFERRED_BUY}', _ABSENT, 'REJECTED'),
    # UNKNOWN: before DEFERRED: is a lost reply, not a deferral.
    ('unknown-before-deferred', f'UNKNOWN: reply lost; {DEFERRED_BUY}', _ABSENT, 'UNKNOWN'),
]


@pytest.mark.parametrize('error,not_submitted,filed', [row[1:] for row in OPEN_REPLIES],
                         ids=[row[0] for row in OPEN_REPLIES])
def test_how_a_refused_opening_is_filed(tmp_path, monkeypatch, error, not_submitted, filed):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
    _failing_approve(sdk, monkeypatch, action='BUY', reply=_reply(error, not_submitted))

    executor._process_signal(make_work(quantity=140))

    opening, = executor.intents.all(kind='OPEN')
    assert opening['status'] == filed
    assert opening['payload']['error'] == str(error)
    assert sdk.approve_calls == [100] and sdk.broker == {}
    assert executor.state.open_position(OWNER, CONID) is None
    # The audit row says which of the two it was, whatever the wording.
    assert _decisions(executor) == [('BUY', 'open_failed', str(error))]
    # REJECTED frees the key, UNKNOWN reserves it.
    reserved = executor.intents.all(strategy=OWNER, conid=CONID, active=True)
    assert [intent['intent_id'] for intent in reserved] == ([] if filed == 'REJECTED' else [opening['intent_id']])


@pytest.mark.parametrize('filed', ['REJECTED', 'UNKNOWN'])
def test_what_the_filing_means_for_the_next_buy(tmp_path, monkeypatch, filed):
    """REJECTED: the next bar's BUY opens. UNKNOWN: it is skipped as reserved."""
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
    # No cooldown: with one, the second BUY is refused as "cooldown active"
    # whichever way the first was filed and this test would show nothing.
    executor.cooldown_seconds = 0
    original = sdk.approve
    text = 'No valid quantity'
    _failing_approve(sdk, monkeypatch, action='BUY', reply=_reply(text, filed == 'REJECTED'))
    executor._process_signal(make_work(quantity=140))
    first, = executor.intents.all(kind='OPEN')
    assert first['status'] == filed
    monkeypatch.setattr(sdk, 'approve', original)

    executor._process_signal(make_work(quantity=140, bar_ts=TS + pd.Timedelta(minutes=1)))

    if filed == 'REJECTED':
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 140
        assert sdk.approve_calls == [100, 101] and sdk.broker[CONID] == 140
    else:
        assert executor.state.open_position(OWNER, CONID) is None
        assert sdk.approve_calls == [100] and sdk.broker == {}
        assert _decisions(executor)[-1] == ('BUY', 'skip', 'unresolved execution intent reserves exposure')


OPEN_EVIDENCE = dict(orderId=4242, orderRef=OWNER, conId=CONID, status='Submitted', action='BUY',
                     totalQuantity=140.0, filled=0.0, avgFillPrice=0.0)


@pytest.mark.parametrize('error,not_submitted', [
    ('order rejected by broker', _ABSENT),
    ('No valid quantity', True),
    (DEFERRED_BUY, _ABSENT),
], ids=['refusal-wording', 'not-submitted', 'deferred'])
def test_an_order_seen_at_the_broker_outranks_whatever_the_reply_said(tmp_path, monkeypatch, error, not_submitted):
    """The reply is reconciled first. An order for the intent is working at the
    broker, so the reservation stands - a REJECTED here would let the next
    signal buy the same shares a second time."""
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
    _failing_approve(sdk, monkeypatch, action='BUY', reply=_reply(error, not_submitted), evidence=OPEN_EVIDENCE)

    executor._process_signal(make_work(quantity=140))

    opening, = executor.intents.all(kind='OPEN')
    assert opening['status'] == 'WORKING' and opening['payload']['order_ids'] == [4242]
    assert executor.intents.all(strategy=OWNER, conid=CONID, active=True) != []
    assert _decisions(executor) == [], 'a recovered order is not an open_failed row'


# (id, where it raised, the exception, how the intent is filed)
OPEN_EXCEPTIONS = [
    # Before approval began nothing can have been sent, whatever the text says.
    ('propose-raises', 'propose', ValueError('proposal cannot be created'), 'REJECTED'),
    ('propose-raises-transport-text', 'propose', ConnectionError('UNKNOWN: connection timed out'), 'REJECTED'),
    ('propose-raises-deferred-text', 'propose', RuntimeError(DEFERRED_BUY), 'REJECTED'),
    # Once approval began, no reply is not proof that the broker did nothing.
    ('approve-raises', 'approve', ConnectionError('connection reset by peer'), 'UNKNOWN'),
    ('approve-raises-refusal-text', 'approve', RuntimeError('order rejected by risk gate'), 'UNKNOWN'),
    ('approve-raises-deferred-text', 'approve', RuntimeError(DEFERRED_BUY), 'UNKNOWN'),
    ('approve-raises-empty', 'approve', TimeoutError(), 'UNKNOWN'),
]


@pytest.mark.parametrize('where,exception,filed', [row[1:] for row in OPEN_EXCEPTIONS],
                         ids=[row[0] for row in OPEN_EXCEPTIONS])
def test_how_an_opening_that_raised_is_filed(tmp_path, monkeypatch, where, exception, filed):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
    if where == 'propose':
        _failing_propose(sdk, monkeypatch, action='BUY', raises=exception)
    else:
        _failing_approve(sdk, monkeypatch, action='BUY', raises=exception)

    executor._process_signal(make_work(quantity=140))

    opening, = executor.intents.all(kind='OPEN')
    assert opening['status'] == filed
    assert opening['payload']['error'] == str(exception)
    assert sdk.broker == {} and executor.state.open_position(OWNER, CONID) is None
    assert len(sdk.approve_calls) == (0 if where == 'propose' else 1)


# ---------------------------------------------------------------------------
# Closes
# ---------------------------------------------------------------------------

def _holding(tmp_path, monkeypatch):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
    executor._process_signal(make_work(quantity=140))
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140
    return executor, sdk


def _sell(executor):
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    close, = executor.intents.all(kind='CLOSE')
    return close


CLOSE_REPLIES = [
    ('reject-word', 'order rejected by broker', _ABSENT, 'REJECTED'),
    ('refus-word', 'refused: exceeds the live position', _ABSENT, 'REJECTED'),
    ('risk-gate-words', 'RISK GATE unavailable', _ABSENT, 'REJECTED'),
    ('no-keyword', 'No valid quantity', _ABSENT, 'UNKNOWN'),
    ('not-submitted-no-keyword', 'No valid quantity', True, 'REJECTED'),
    ('not-submitted-false', 'No valid quantity', False, 'UNKNOWN'),
    ('not-submitted-must-be-true-itself', 'No valid quantity', 'yes', 'UNKNOWN'),
    ('reject-and-connection', 'rejected: connection lost', _ABSENT, 'UNKNOWN'),
    ('reject-and-timed-out', 'UNKNOWN: order rejected? the request timed out', _ABSENT, 'UNKNOWN'),
    ('not-submitted-beats-transport-word', 'rejected: connection lost', True, 'REJECTED'),
    # A trader DEFERRED verdict is neither: the same request waits and retries.
    ('deferred-bare', DEFERRED_SELL, _ABSENT, 'WAITING'),
    ('deferred-and-not-submitted', DEFERRED_SELL, True, 'WAITING'),
    ('deferred-behind-server-wrapper', f'REJECTED: intent abc: {DEFERRED_SELL}', _ABSENT, 'WAITING'),
    ('unknown-before-deferred', f'UNKNOWN: reply lost; {DEFERRED_SELL}', _ABSENT, 'UNKNOWN'),
]


@pytest.mark.parametrize('error,not_submitted,filed', [row[1:] for row in CLOSE_REPLIES],
                         ids=[row[0] for row in CLOSE_REPLIES])
def test_how_a_refused_close_is_filed(tmp_path, monkeypatch, error, not_submitted, filed):
    executor, sdk = _holding(tmp_path, monkeypatch)
    _failing_approve(sdk, monkeypatch, action='SELL', reply=_reply(error, not_submitted))

    close = _sell(executor)

    assert close['status'] == filed
    assert close['payload']['error'] == (error[error.index('DEFERRED:'):] if filed == 'WAITING' else error)
    assert sdk.approve_calls == [100, 101] and sdk.broker[CONID] == 140
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140, 'the holding is still there'
    last = _decisions(executor)[-1]
    assert last[:2] == ('SELL', 'close_deferred' if filed == 'WAITING' else 'close_failed')


CLOSE_EXCEPTIONS = [
    ('propose-raises', 'propose', OSError('proposal store unavailable'), 'REJECTED'),
    ('propose-raises-deferred-text', 'propose', RuntimeError(DEFERRED_SELL), 'REJECTED'),
    ('approve-raises', 'approve', ConnectionError('connection reset by peer'), 'UNKNOWN'),
    ('approve-raises-refusal-text', 'approve', RuntimeError('order rejected'), 'UNKNOWN'),
    # The trader's DEFERRED verdict can also arrive as the exception itself.
    ('approve-raises-deferred', 'approve', RuntimeError(DEFERRED_SELL), 'WAITING'),
    ('approve-raises-wrapped-deferred', 'approve', RuntimeError(f'REJECTED: intent abc: {DEFERRED_SELL}'), 'WAITING'),
    ('approve-raises-unknown-before-deferred', 'approve',
     RuntimeError(f'UNKNOWN: reply lost; {DEFERRED_SELL}'), 'UNKNOWN'),
]


@pytest.mark.parametrize('where,exception,filed', [row[1:] for row in CLOSE_EXCEPTIONS],
                         ids=[row[0] for row in CLOSE_EXCEPTIONS])
def test_how_a_close_that_raised_is_filed(tmp_path, monkeypatch, where, exception, filed):
    executor, sdk = _holding(tmp_path, monkeypatch)
    if where == 'propose':
        _failing_propose(sdk, monkeypatch, action='SELL', raises=exception)
    else:
        _failing_approve(sdk, monkeypatch, action='SELL', raises=exception)

    close = _sell(executor)

    assert close['status'] == filed
    assert sdk.broker[CONID] == 140 and executor.state.open_position(OWNER, CONID)['quantity'] == 140
    assert len(sdk.approve_calls) == (1 if where == 'propose' else 2)
    if filed == 'WAITING':
        assert close['payload']['deferred_reason'].startswith('DEFERRED: SELL 140 not placed')
        assert close['payload']['deferred_count'] == 1 and close['payload']['proposal_id'] is None


CLOSE_EVIDENCE = dict(orderId=5151, orderRef=OWNER, conId=CONID, status='Submitted', action='SELL',
                      totalQuantity=140.0, filled=0.0, avgFillPrice=0.0)


@pytest.mark.parametrize('error,not_submitted', [('order rejected by broker', _ABSENT), ('No valid quantity', True)],
                         ids=['refusal-wording', 'not-submitted'])
def test_a_close_seen_at_the_broker_is_not_filed_as_refused(tmp_path, monkeypatch, error, not_submitted):
    """Filed REJECTED, the working SELL would be joined by a second one."""
    executor, sdk = _holding(tmp_path, monkeypatch)
    _failing_approve(sdk, monkeypatch, action='SELL', reply=_reply(error, not_submitted), evidence=CLOSE_EVIDENCE)

    close = _sell(executor)

    assert close['status'] == 'WORKING' and close['payload']['order_ids'] == [5151]
    executor.manage_positions()
    assert len(executor.intents.all(kind='CLOSE')) == 1 and sdk.approve_calls == [100, 101]


# ---------------------------------------------------------------------------
# Protective stops
# ---------------------------------------------------------------------------

# A stop's vocabulary is NARROWER than an open's or a close's: 'risk gate' is
# not a refusal word and 'timed out' is not a transport word. Pinned as found.
STOP_REPLIES = [
    ('reject-word', 'broker rejected: no route', _ABSENT, 'REJECTED'),
    ('refus-word-any-case', 'REFUSED: quantity exceeds the live position', _ABSENT, 'REJECTED'),
    ('risk-gate-is-not-a-stop-refusal', 'risk gate: blocked', _ABSENT, 'UNKNOWN'),
    ('no-keyword', 'No valid quantity', _ABSENT, 'UNKNOWN'),
    ('not-submitted-no-keyword', 'No valid quantity', True, 'REJECTED'),
    ('not-submitted-false', 'No valid quantity', False, 'UNKNOWN'),
    ('not-submitted-must-be-true-itself', 'No valid quantity', 1, 'UNKNOWN'),
    ('reject-and-timeout', 'rejected: timeout', _ABSENT, 'UNKNOWN'),
    ('reject-and-connection', 'rejected: connection lost', _ABSENT, 'UNKNOWN'),
    ('reject-and-unknown', 'UNKNOWN: rejected?', _ABSENT, 'UNKNOWN'),
    ('timed-out-is-not-a-stop-transport-word', 'rejected: request timed out', _ABSENT, 'REJECTED'),
    ('not-submitted-beats-transport-word', 'rejected: connection lost', True, 'REJECTED'),
    # No deferral handling for a stop: only the wording and the statement count.
    ('deferred-bare', DEFERRED_SELL, _ABSENT, 'UNKNOWN'),
    ('deferred-and-not-submitted', DEFERRED_SELL, True, 'REJECTED'),
    ('deferred-behind-server-wrapper', f'REJECTED: intent abc: {DEFERRED_SELL}', _ABSENT, 'REJECTED'),
]


@pytest.mark.parametrize('error,not_submitted,filed', [row[1:] for row in STOP_REPLIES],
                         ids=[row[0] for row in STOP_REPLIES])
def test_how_a_refused_stop_is_filed(tmp_path, monkeypatch, error, not_submitted, filed):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch, protective_pct='8')
    attempts = []

    def refuse(**kwargs):
        attempts.append(kwargs)
        return _reply(error, not_submitted)

    monkeypatch.setattr(sdk, 'place_protective_order', refuse)

    executor._process_signal(make_work(quantity=140))

    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140
    stop, = executor.intents.all(kind='PROTECTIVE')
    assert stop['status'] == filed and stop['payload']['error'] == error
    assert len(attempts) == 1 and attempts[0]['quantity'] == 140 and attempts[0]['aux_price'] == 92.0
    assert executor.state.open_position(OWNER, CONID)['protective_order_id'] is None
    # REJECTED is retried (with backoff); UNKNOWN holds the key until resolved.
    assert executor._retry_blocked('protective', OWNER, CONID) is False
    executor.manage_positions()
    assert len(attempts) == (2 if filed == 'REJECTED' else 1)
