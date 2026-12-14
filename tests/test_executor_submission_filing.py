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
    assert opening['payload']['error'] == error, 'what the reply said stays on file beside what the broker showed'
    assert executor.intents.all(strategy=OWNER, conid=CONID, active=True) != []
    assert _decisions(executor) == [], 'a recovered order is not an open_failed row'


def test_a_failed_reply_is_on_file_before_the_broker_is_asked_about_it(tmp_path, monkeypatch):
    """Asking can fail. The reply is filed UNKNOWN - key reserved, its text
    recorded - BEFORE the reconciliation that follows it. Here that read finds
    the order and the local store then faults: what is left behind is an
    intent that says what the trader answered and which order the broker
    showed, not a bare SUBMITTING claim."""
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
    _failing_approve(sdk, monkeypatch, action='BUY', reply=_reply('order rejected by broker'),
                     evidence=OPEN_EVIDENCE)
    monkeypatch.setattr(executor.state, 'apply_fill', _raiser(OSError('disk full')))

    with pytest.raises(OSError, match='disk full'):
        executor._process_signal(make_work(quantity=140))

    opening, = executor.intents.all(kind='OPEN')
    assert opening['status'] == 'UNKNOWN' and opening['payload']['error'] == 'order rejected by broker'
    assert opening['payload']['order_ids'] == [4242]
    assert [intent['intent_id'] for intent in executor.intents.all(strategy=OWNER, conid=CONID, active=True)] == \
        [opening['intent_id']], 'the key stays reserved'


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
    assert close['payload']['error'] == error, 'what the reply said stays on file beside what the broker showed'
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


# ---------------------------------------------------------------------------
# The decision is trader/trading/submission_outcome.py; the worker hands it the
# facts. These pin the hand-off and the contract (they need the new module).
# ---------------------------------------------------------------------------

import deal  # noqa: E402
from hypothesis import strategies as st  # noqa: E402

from trader.strategy import auto_executor as auto_executor_module  # noqa: E402
from trader.trading import submission_outcome as outcome_module  # noqa: E402
from trader.trading.submission_outcome import classify_submission, deferral_text, submission_outcome  # noqa: E402


@pytest.fixture
def classified(monkeypatch):
    """Every call the worker makes to the classifier, with its answer."""
    calls = []

    def spy(*arguments):
        answer = classify_submission(*arguments)
        calls.append(arguments + (answer,))
        return answer

    monkeypatch.setattr(auto_executor_module, 'classify_submission', spy)
    return calls


class TestTheWorkerHandsTheClassifierTheFactsAsTheyAre:
    def test_a_refused_opening(self, tmp_path, monkeypatch, classified):
        sdk = SnapshotSDK()
        executor, _ = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
        _failing_approve(sdk, monkeypatch, action='BUY', reply=_reply('No valid quantity', True))
        executor._process_signal(make_work(quantity=140))
        # Asked twice: before the reconcile (is it a deferred close?) and after
        # it, with what the broker showed.
        assert classified == [('OPEN', True, False, 'No valid quantity', True, False, 'REJECTED')] * 2

    def test_an_opening_whose_order_is_seen_at_the_broker(self, tmp_path, monkeypatch, classified):
        sdk = SnapshotSDK()
        executor, _ = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
        _failing_approve(sdk, monkeypatch, action='BUY', reply=_reply('order rejected', _ABSENT),
                         evidence=OPEN_EVIDENCE)
        executor._process_signal(make_work(quantity=140))
        assert classified == [('OPEN', True, False, 'order rejected', False, False, 'REJECTED'),
                              ('OPEN', True, False, 'order rejected', False, True, 'UNKNOWN')]

    @pytest.mark.parametrize('where,started', [('propose', False), ('approve', True)])
    def test_an_opening_that_raised(self, tmp_path, monkeypatch, classified, where, started):
        sdk = SnapshotSDK()
        executor, _ = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
        failure = RuntimeError('boom')
        if where == 'propose':
            _failing_propose(sdk, monkeypatch, action='BUY', raises=failure)
        else:
            _failing_approve(sdk, monkeypatch, action='BUY', raises=failure)
        executor._process_signal(make_work(quantity=140))
        assert classified == [('OPEN', started, True, 'boom', False, False, 'UNKNOWN' if started else 'REJECTED')]

    def test_a_deferred_close_is_decided_before_anything_is_reconciled(self, tmp_path, monkeypatch, classified):
        executor, sdk = _holding(tmp_path, monkeypatch)
        _failing_approve(sdk, monkeypatch, action='SELL', reply=_reply(DEFERRED_SELL, True))
        classified.clear()
        close = _sell(executor)
        assert classified == [('CLOSE', True, False, DEFERRED_SELL, True, False, 'DEFERRED')]
        assert close['status'] == 'WAITING'

    def test_a_refused_stop(self, tmp_path, monkeypatch, classified):
        sdk = SnapshotSDK()
        executor, _ = build_executor(tmp_path, sdk, monkeypatch, protective_pct='8')
        monkeypatch.setattr(sdk, 'place_protective_order', lambda **kwargs: _reply('risk gate: blocked', 1))
        executor._process_signal(make_work(quantity=140))
        assert classified == [('PROTECTIVE', True, False, 'risk gate: blocked', False, False, 'UNKNOWN')]

    def test_the_executors_own_deferral_reader_is_the_modules(self):
        from trader.strategy.auto_executor import AutoExecutor
        for text in (DEFERRED_SELL, f'REJECTED: intent a: {DEFERRED_SELL}', f'UNKNOWN: x {DEFERRED_SELL}', '', None):
            assert AutoExecutor._deferral_text(text) == deferral_text(text)


def _run_on_generated_calls(function, calls, count, record, seed=20261211):
    """deal's own Hypothesis run of a contracted function (``deal.cases``), over
    whole calls drawn from ``calls`` - a strategy of argument dicts.
    ``record(arguments, answer)`` is shown every call that was made.

    NOT over inputs drawn from the annotations, which is what ``deal.cases``
    does when left alone. ``kind: str`` is then arbitrary text and never one of
    the three kinds, and a generated message all but never carries a marker:
    300 of 300 filings left on the function's first line, and the run passed
    with the trader's ``not_submitted`` statement ignored, the opening deferral
    removed or an order seen at the broker filed REJECTED (review, 2026-12-11).
    A run over generated inputs says something only about what it reaches - so
    the caller counts that, and asserts it.

    Seeded: the same calls every run, so what is asserted about them is not a
    matter of luck. No deadline: on a loaded machine a slow example is not a
    finding."""
    import inspect
    import operator

    import hypothesis
    one_call = st.shared(calls, key=f'one call of {function.__name__}')

    @deal.cases(function, count=count, seed=seed,
                kwargs={name: one_call.map(operator.itemgetter(name))
                        for name in inspect.signature(function).parameters},
                settings=hypothesis.settings(
                    database=None, max_examples=count, deadline=None, report_multiple_bugs=False, print_blob=True,
                    suppress_health_check=[hypothesis.HealthCheck.filter_too_much, hypothesis.HealthCheck.too_slow]))
    def run(case):
        record(dict(case.kwargs), case())

    run()


_KINDS = ('OPEN', 'CLOSE', 'PROTECTIVE')
_FACTS_OF_A_FAILURE = ('approve_started', 'raised', 'not_submitted', 'order_ids_recovered', 'deferred', 'ambiguous',
                       'refused')


def _mostly(value):
    return st.sampled_from([value, value, value, not value])


# A failed submission, mostly a plain failed reply (the trader was asked, it
# answered, no order was found) - where the trader's statement and the wording
# decide - and now and then a kind of order nobody has heard of.
_A_KIND = st.sampled_from(_KINDS * 5 + ('SOMETHING_ELSE',))
_FILINGS = st.fixed_dictionaries(dict(
    kind=_A_KIND, approve_started=_mostly(True), raised=_mostly(False), not_submitted=_mostly(False),
    order_ids_recovered=_mostly(False), deferred=st.booleans(), ambiguous=st.booleans(), refused=st.booleans()))
# The reply as text: built from the markers and from words of both vocabularies.
_REPLY_PIECES = ['DEFERRED: SELL 140 not placed', 'REJECTED: intent a: DEFERRED: BUY not placed', 'UNKNOWN: reply lost',
                 'order rejected', 'Refused', 'refused by the risk gate', 'risk gate: blocked', 'timeout',
                 'request timed out', 'connection lost', 'post-trade leverage exceeds limit', 'No valid quantity', '']
_REPLIES = st.fixed_dictionaries(dict(
    kind=_A_KIND, approve_started=_mostly(True), raised=_mostly(False),
    error_text=st.lists(st.sampled_from(_REPLY_PIECES), min_size=1, max_size=3).map('; '.join),
    not_submitted=_mostly(False), order_ids_recovered=_mostly(False)))
# Messages built from the markers themselves (random text almost never holds one).
_MARKED = st.lists(st.sampled_from(['DEFERRED:', 'UNKNOWN:', ' x ', 'REJECTED: intent a: ', 'deferred:', 'unknown:',
                                    'DEFERRED', 'UNKNOWN', ':']), max_size=8).map(''.join)
_MESSAGES = st.fixed_dictionaries(dict(message=st.one_of(_MARKED, _MARKED, st.text(max_size=20), st.none())))


def _decided_by(function, arguments, answer, facts):
    """The facts of ``facts`` that DECIDED this call: negate that one fact and
    the (bare) function answers something else. Those are the calls on which a
    function that ignores the fact is wrong."""
    bare = deal.introspection.unwrap(function)
    return [fact for fact in facts if bare(**dict(arguments, **{fact: not arguments[fact]})) != answer]


def _what_the_generated_filings_reach(seed=20261211, count=2000):
    """``submission_outcome`` on generated calls: how often each answer was
    given, and - under (kind, fact) - how often that fact decided the filing of
    that kind of order."""
    import collections

    reached = collections.Counter()

    def record(arguments, answer):
        reached[answer] += 1
        for fact in _decided_by(submission_outcome, arguments, answer, _FACTS_OF_A_FAILURE):
            reached[arguments['kind'], fact] += 1

    _run_on_generated_calls(submission_outcome, _FILINGS, count, record, seed)
    return reached


def _what_the_generated_replies_reach(seed=20261211, count=1500):
    """``classify_submission`` on generated calls: the answers, how often each
    fact decided the filing of each kind of order - 'error_text' when the same
    failure with no text at all is filed differently - and the three shapes its
    own contract speaks about."""
    import collections

    reached = collections.Counter()
    bare = deal.introspection.unwrap(classify_submission)
    facts = ('approve_started', 'raised', 'not_submitted', 'order_ids_recovered')

    def record(arguments, answer):
        kind = arguments['kind']
        reached[answer] += 1
        for fact in _decided_by(classify_submission, arguments, answer, facts):
            reached[kind, fact] += 1
        if bare(**dict(arguments, error_text='')) != answer:
            reached[kind, 'error_text'] += 1
        if kind not in _KINDS:
            return
        if arguments['order_ids_recovered'] and bare(**dict(arguments, order_ids_recovered=False)) == 'REJECTED':
            reached['a refusal, were it not for the order seen at the broker'] += 1
        if arguments['raised'] and arguments['approve_started'] and answer == 'UNKNOWN':
            reached['an exception once approval began'] += 1
        if 'DEFERRED:' in arguments['error_text'] and answer != 'DEFERRED':
            reached['a DEFERRED: marker that is not a deferred close'] += 1

    _run_on_generated_calls(classify_submission, _REPLIES, count, record, seed)
    return reached


def _what_the_generated_messages_reach(seed=20261211, count=1200):
    """``deferral_text`` on generated messages: verdicts read and not read, and
    the shapes that make the reading hard."""
    import collections

    reached = collections.Counter()

    def record(arguments, answer):
        message = arguments['message'] or ''
        reached['a deferral' if answer is not None else 'no deferral'] += 1
        if answer is None and 'DEFERRED:' in message:
            reached['UNKNOWN: before the marker: a lost reply'] += 1
        if answer is not None and message.count('DEFERRED:') > 1:
            reached['two markers'] += 1
        if answer is not None and 'UNKNOWN:' in answer:
            reached['UNKNOWN: after the marker'] += 1
        if answer is not None and not message.startswith('DEFERRED:'):
            reached['a marker behind other text'] += 1

    _run_on_generated_calls(deferral_text, _MESSAGES, count, record, seed)
    return reached


def _objections(function, arguments, result):
    deal.introspection.init_all(function)
    messages = []
    for contract in deal.introspection.get_contracts(function):
        if isinstance(contract, deal.introspection.Ensure):
            try:
                contract.validate(**arguments, result=result)
            except contract.exception_type as violation:
                messages.append(violation.message)
    return messages


_REPLY = dict(kind='OPEN', approve_started=True, raised=False, not_submitted=False, order_ids_recovered=False,
              deferred=False, ambiguous=False, refused=True)


class TestTheContractOnTheFiling:
    """The contract must object to a WRONG answer - handed one here - or it
    would hold for any decision table at all."""

    def test_the_real_answer_satisfies_it(self):
        assert submission_outcome(**_REPLY) == 'REJECTED'
        assert _objections(submission_outcome, _REPLY, 'REJECTED') == []

    @pytest.mark.parametrize('change,wrong,objection', [
        (dict(order_ids_recovered=True), 'REJECTED', 'an order seen at the broker is never filed as refused'),
        (dict(raised=True), 'REJECTED', 'no reply once approval began is not proof that nothing was sent'),
        (dict(ambiguous=True), 'REJECTED',
         'a reply that names a transport failure is a refusal only if the trader says nothing was sent'),
        (dict(refused=False), 'REJECTED', "a reply is a refusal only by the trader's statement or by its wording"),
        (dict(refused=False, not_submitted=True), 'UNKNOWN',
         'what the trader states was never sent is never left UNKNOWN'),
        (dict(), 'UNKNOWN', 'a refusal in plain words is never left UNKNOWN'),
        (dict(raised=True, approve_started=False), 'UNKNOWN', 'a failure before approval began sent nothing'),
        (dict(kind='SOMETHING_ELSE'), 'REJECTED', 'an unrecognised kind of submission is never declared unsent'),
        (dict(), 'DEFERRED', 'DEFERRED is a close the trader deferred once approval began - nothing else'),
        (dict(kind='CLOSE', deferred=True), 'REJECTED',
         'DEFERRED is a close the trader deferred once approval began - nothing else'),
        (dict(kind='PROTECTIVE', deferred=True), 'DEFERRED',
         'DEFERRED is a close the trader deferred once approval began - nothing else'),
        # an opening the trader deferred: a refusal even with no refusal word
        (dict(deferred=True, refused=False), 'UNKNOWN',
         'an opening the trader deferred was never sent: it is a refusal'),
        (dict(deferred=True, ambiguous=True), 'UNKNOWN',
         'an opening the trader deferred was never sent: it is a refusal'),
        # ...which is an OPENING's exception: a stop is filed by its wording alone
        (dict(kind='PROTECTIVE', deferred=True, refused=False), 'REJECTED',
         "a reply is a refusal only by the trader's statement or by its wording"),
        (dict(kind='PROTECTIVE', deferred=True, ambiguous=True), 'REJECTED',
         'a reply that names a transport failure is a refusal only if the trader says nothing was sent'),
        # a reply that answers no request (unreachable) is still no refusal
        (dict(approve_started=False), 'REJECTED', 'a reply with no request behind it is never a refusal'),
        (dict(approve_started=False, not_submitted=True), 'REJECTED',
         'a reply with no request behind it is never a refusal'),
    ])
    def test_a_wrong_answer_is_objected_to_by_name(self, change, wrong, objection):
        arguments = dict(_REPLY, **change)
        assert objection in _objections(submission_outcome, arguments, wrong)
        assert submission_outcome(**arguments) != wrong

    def test_an_answer_outside_the_three_is_objected_to(self):
        assert _objections(submission_outcome, _REPLY, 'WAITING') != []

    def test_the_contract_leaves_no_combination_open(self):
        """For each of the 512 combinations of the eight facts exactly ONE answer
        satisfies the contract - the one the function gives. The contract is
        therefore the whole decision table, and CrossHair's "confirmed over all
        paths" on this function says the function IS that table."""
        import itertools
        facts = ('kind', 'approve_started', 'raised', 'not_submitted', 'order_ids_recovered', 'deferred',
                 'ambiguous', 'refused')
        count = 0
        for values in itertools.product(('OPEN', 'CLOSE', 'PROTECTIVE', 'SOMETHING_ELSE'), *([(False, True)] * 7)):
            case = dict(zip(facts, values))
            allowed = [answer for answer in ('REJECTED', 'UNKNOWN', 'DEFERRED')
                       if _objections(submission_outcome, case, answer) == []]
            assert allowed == [submission_outcome(**case)], case
            count += 1
        assert count == 512

    def test_the_text_level_contract_objects_too(self):
        arguments = dict(kind='CLOSE', approve_started=True, raised=False, error_text=DEFERRED_SELL,
                         not_submitted=False, order_ids_recovered=False)
        assert _objections(classify_submission, arguments, 'DEFERRED') == []
        assert _objections(classify_submission, arguments, 'REJECTED') == [
            'DEFERRED is a close the trader deferred once approval began - nothing else']
        assert _objections(classify_submission, dict(arguments, order_ids_recovered=True, error_text='x'),
                           'REJECTED') == ['an order seen at the broker is never filed as refused']
        assert _objections(classify_submission, dict(arguments, raised=True, error_text='x'), 'REJECTED') == [
            'no reply once approval began is not proof that nothing was sent']

    @pytest.mark.parametrize('message,wrong', [
        ('DEFERRED: x', None),                 # a verdict not recognised
        ('DEFERRED: x', 'EFERRED: x'),         # not quoted from its marker
        ('a DEFERRED: x', 'DEFERRED: y'),      # not the tail of the message
        ('UNKNOWN: a DEFERRED: x', 'DEFERRED: x'),   # a lost reply read as a deferral
        ('DEFERRED: a; DEFERRED: b', 'DEFERRED: b'),  # quoted from a later marker
        ('UNKNOWN: a DEFERRED: x UNKNOWN: b', 'DEFERRED: x UNKNOWN: b'),   # the LAST UNKNOWN consulted
    ])
    def test_the_deferral_readers_contract_objects_to_a_wrong_reading(self, message, wrong):
        assert _objections(deferral_text, dict(message=message), wrong) != []
        assert _objections(deferral_text, dict(message=message), deferral_text(message)) == []

    def test_it_runs_on_every_call(self, monkeypatch):
        contracts = getattr(submission_outcome, '__deal_contract')        # where deal keeps a function's contracts
        monkeypatch.setattr(contracts, 'func', lambda *arguments, **named: 'REJECTED')
        assert outcome_module.submission_outcome(**_REPLY) == 'REJECTED'
        with pytest.raises(deal.PostContractError) as stopped:
            outcome_module.submission_outcome(**dict(_REPLY, order_ids_recovered=True))
        assert stopped.value.message == 'an order seen at the broker is never filed as refused'

    def test_the_contracts_hold_on_generated_inputs(self):
        """deal's own Hypothesis integration, over calls that REACH: the
        contracts object to none of the real answers - and those answers are
        all three filings, decided by every fact that can decide them. (Drawn
        from the annotations the kind was never one of the three, and one
        message in 300 carried a marker: nothing past the first line of the
        filing was reached.)"""
        import itertools

        # The filing, from its eight facts.
        reached = _what_the_generated_filings_reach()
        assert min(reached[answer] for answer in ('REJECTED', 'UNKNOWN', 'DEFERRED')) >= 30, reached
        # Which fact can decide which kind's filing is counted from the function
        # itself, over all of its combinations - not from the generated calls.
        can_decide = set()
        for values in itertools.product(_KINDS, *([(False, True)] * 7)):
            case = dict(zip(('kind',) + _FACTS_OF_A_FAILURE, values))
            can_decide |= {(case['kind'], fact) for fact in _decided_by(
                submission_outcome, case, submission_outcome(**case), _FACTS_OF_A_FAILURE)}
        assert len(can_decide) == 20 and ('PROTECTIVE', 'deferred') not in can_decide   # a stop is never deferred
        assert {pair: reached[pair] for pair in can_decide if reached[pair] < 5} == {}, reached

        # The reading of a reply: text built from the markers and from both
        # vocabularies, so that the wording decides.
        reached = _what_the_generated_replies_reach()
        assert min(reached[answer] for answer in ('REJECTED', 'UNKNOWN', 'DEFERRED')) >= 20, reached
        decides = [(kind, fact) for kind in _KINDS for fact in (
            'approve_started', 'raised', 'not_submitted', 'order_ids_recovered', 'error_text')]
        shapes = ['a refusal, were it not for the order seen at the broker', 'an exception once approval began',
                  'a DEFERRED: marker that is not a deferred close']
        assert {what: reached[what] for what in decides + shapes if reached[what] < 10} == {}, reached

        # The deferral reader, over messages built from the markers.
        reached = _what_the_generated_messages_reach()
        shapes = ['a deferral', 'no deferral', 'UNKNOWN: before the marker: a lost reply', 'two markers',
                  'UNKNOWN: after the marker', 'a marker behind other text']
        assert {shape: reached[shape] for shape in shapes if reached[shape] < 15} == {}, reached


def test_TODAY_a_stops_vocabulary_is_narrower_than_an_opens_or_a_closes():
    """As found, not blessed, and deliberately not in tests/invariants: the same
    two replies are filed differently for a stop. Whether a stop should know
    'risk gate' and 'timed out' is the owner's decision."""
    assert classify_submission('PROTECTIVE', True, False, 'risk gate: blocked', False, False) == 'UNKNOWN'
    assert classify_submission('OPEN', True, False, 'risk gate: blocked', False, False) == 'REJECTED'
    assert classify_submission('CLOSE', True, False, 'risk gate: blocked', False, False) == 'REJECTED'
    assert classify_submission('PROTECTIVE', True, False, 'rejected: request timed out', False, False) == 'REJECTED'
    assert classify_submission('OPEN', True, False, 'rejected: request timed out', False, False) == 'UNKNOWN'
    assert classify_submission('CLOSE', True, False, 'rejected: request timed out', False, False) == 'UNKNOWN'


# ---------------------------------------------------------------------------
# A submission under an intent the journal holds as finished (owner decision
# 64, BUG-117 / BUG-118: a finished intent stays finished in the store).
#
# The store no longer lets SUBMITTING be written over a status that has ended,
# so the first write of a submission can be "not taken". One executor never
# hands a finished intent to its submission; a second writer on the journal
# (which the contract excludes) can finish it after this pass read it. An
# order sent under it then would be at the broker under an intent whose status
# can no longer leave final: a FILLED, REJECTED or RESOLVED intent is never
# read again, and its fill would never reach the holding.
# ---------------------------------------------------------------------------

def _another_writer_finishes(executor, kind, status):
    """A second connection to the journal writes ``status`` onto the next ``kind`` intent after
    this pass has read it and just before its submission. Returns the ids it wrote, and its undo."""
    from trader.strategy.execution_intents import IntentStore
    other = IntentStore(executor.state.db.db_path)
    submit, written = executor._submit_intent, []

    def written_first(intent):
        if intent['kind'] == kind and not written:
            other.update({'intent_id': intent['intent_id']}, status=status)
            written.append(intent['intent_id'])
        return submit(intent)

    executor._submit_intent = written_first

    def undo():
        executor._submit_intent = submit
        other.journal.close()
    return written, undo


def _finished_warnings(caplog):
    return [record.getMessage() for record in caplog.records
            if record.levelname == 'WARNING' and 'stays finished' in record.getMessage()]


@pytest.mark.parametrize('status', ['FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED'])
def test_a_close_is_not_sent_under_an_intent_another_writer_finished_and_goes_out_under_a_new_one(
        tmp_path, monkeypatch, caplog, status):
    executor, sdk = _holding(tmp_path, monkeypatch)
    finished, undo = _another_writer_finishes(executor, 'CLOSE', status)
    try:
        with caplog.at_level('WARNING'):
            executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        # Nothing was proposed or approved under it, and it is as the other writer left it.
        assert [call['action'] for call in sdk.propose_calls] == ['BUY'] and len(sdk.approve_calls) == 1
        assert sdk.broker[CONID] == 140 and executor.state.open_position(OWNER, CONID)['quantity'] == 140
        left = executor.intents.get(finished[0])
        assert left['status'] == status and not left['payload'].get('proposal_id')
        assert not left['payload'].get('order_ids')
        said = _finished_warnings(caplog)
        assert len(said) == 1 and finished[0] in said[0] and f'is {status} in the journal' in said[0]
        assert 'nothing is proposed or sent under it' in said[0] and 'new intent at the next pass' in said[0]
    finally:
        undo()

    # The exit request is durable: the next pass takes it up under a new intent, whole.
    executor.manage_positions()
    assert [(call['action'], call['quantity']) for call in sdk.propose_calls] == [('BUY', 140), ('SELL', 140.0)]
    assert sdk.propose_calls[-1]['metadata']['client_intent_id'] != finished[0]
    assert sdk.broker[CONID] == 0 and executor.state.open_position(OWNER, CONID) is None
    closes = {intent['intent_id']: intent['status'] for intent in executor.intents.all(kind='CLOSE')}
    assert closes.pop(finished[0]) == status and list(closes.values()) == ['FILLED']
    assert len(_finished_warnings(caplog)) == 1


@pytest.mark.parametrize('status', ['FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED'])
def test_an_opening_is_not_sent_under_an_intent_another_writer_finished(tmp_path, monkeypatch, caplog, status):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch, protective_pct='0')
    finished, undo = _another_writer_finishes(executor, 'OPEN', status)
    try:
        with caplog.at_level('WARNING'):
            executor._process_signal(make_work(quantity=140))
    finally:
        undo()
    assert sdk.propose_calls == [] and sdk.approve_calls == [] and not sdk.broker.get(CONID)
    assert executor.state.open_position(OWNER, CONID) is None
    assert executor.intents.get(finished[0])['status'] == status
    said = _finished_warnings(caplog)
    assert len(said) == 1 and finished[0] in said[0] and 'new intent at the next pass' not in said[0]


@pytest.mark.parametrize('held', ['CREATED', 'WAITING', 'SUBMITTING', 'UNKNOWN', 'WORKING'])
def test_a_submission_under_an_intent_that_has_not_finished_goes_out(tmp_path, monkeypatch, caplog, held):
    """The stop is for a FINISHED intent only: whatever else another writer left it as, the
    close is sent (it was, before the rule)."""
    executor, sdk = _holding(tmp_path, monkeypatch)
    written, undo = _another_writer_finishes(executor, 'CLOSE', held)
    try:
        with caplog.at_level('WARNING'):
            executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    finally:
        undo()
    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL']
    assert sdk.broker[CONID] == 0 and executor.state.open_position(OWNER, CONID) is None
    assert executor.intents.get(written[0])['status'] == 'FILLED' and _finished_warnings(caplog) == []
