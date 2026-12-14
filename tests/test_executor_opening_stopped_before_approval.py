"""An opening stopped between its proposal and its approval is said and recorded (BUG-328).

A strategy's BUY is proposed; in that moment its deployment is disabled, the
kill switch is set or the live arm is removed. The executor re-checks just
before approval, files the intent REJECTED ("opening authority revoked before
approval") and approves nothing. Until this repair it said nothing: no log
line, and no row in the decisions ``mmr strategies signals`` shows - every
other refused opening leaves both.

Now, for each of the three reasons: the intent is REJECTED as before, ONE
WARNING names the strategy, the instrument and the reason, ONE decision row
('BUY', 'refused', ...) is written, nothing is approved. The row is not an
'open' row: the bar is not marked as executed.

The fixture is ``tests/test_executor_pending_proposal.py``'s (the real
proposer and proposal store).
"""
from __future__ import annotations

import logging

import pytest

from test_executor_pending_proposal import _a_fresh_bar, _revoked_opening  # noqa: F401  (an autouse fixture)
from test_intent_support import CONID, OWNER, TS

REASONS = {
    'authority': 'its deployment authority was withdrawn',
    'kill-switch': 'the kill switch (MMR_AUTO_EXECUTE_DISABLED) was set',
    'live-arm': 'the live arm (MMR_AUTO_EXECUTE_LIVE) was removed',
}


def _decisions(executor) -> list:
    return [tuple(row) for row in executor.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? ORDER BY created',
        [OWNER], fetch='all')]


@pytest.mark.parametrize('cause', list(REASONS))
def test_an_opening_stopped_before_approval_is_rejected_said_once_and_recorded_once(
        tmp_path, monkeypatch, caplog, cause):
    with caplog.at_level(logging.INFO):
        executor, sdk, store, opening = _revoked_opening(tmp_path, monkeypatch, cause)
    try:
        assert (opening['strategy'], opening['conid']) == (OWNER, CONID)
        assert opening['status'] == 'REJECTED'
        assert opening['payload']['error'] == 'opening authority revoked before approval'
        assert sdk.approve_calls == [] and sdk.broker == {}, 'nothing is approved'

        said = [record for record in caplog.records if 'opening stopped before approval' in record.getMessage()]
        assert len(said) == 1, [record.getMessage() for record in said]
        assert said[0].levelno == logging.WARNING
        proposal = opening['payload']['proposal_id']
        assert said[0].getMessage() == (
            f'auto-executor: {OWNER} conId {CONID} BUY - opening stopped before approval: {REASONS[cause]}; '
            f'proposal #{proposal} was not approved and nothing was sent')
        assert not [record for record in caplog.records if record.levelno >= logging.ERROR]

        assert _decisions(executor) == [('BUY', 'refused', f'opening stopped before approval: {REASONS[cause]}')]
        assert not executor.state.executed_for_bar(OWNER, CONID, TS), 'a refusal does not mark the bar as executed'
    finally:
        executor.intents.journal.close()


def test_a_decision_row_that_cannot_be_written_leaves_the_refusal_filed_as_it_was(tmp_path, monkeypatch, caplog):
    """The report is not the refusal. With the decision log unwritable the
    intent is REJECTED with the same text, nothing is approved, and the store's
    failure is said - it is not raised into the handler that would file the
    intent again under the store's error."""
    from trader.strategy.auto_executor import AutoExecState

    def unwritable(self, *args, **kwargs):
        raise OSError('disk full')

    monkeypatch.setattr(AutoExecState, 'log_decision', unwritable)
    with caplog.at_level(logging.INFO):
        executor, sdk, _store, opening = _revoked_opening(tmp_path, monkeypatch, 'authority')
    try:
        assert opening['status'] == 'REJECTED'
        assert opening['payload']['error'] == 'opening authority revoked before approval'
        assert sdk.approve_calls == [] and sdk.broker == {}
        errors = [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR]
        assert len(errors) == 1 and 'could not be written' in errors[0] and opening['intent_id'] in errors[0]
    finally:
        executor.intents.journal.close()
