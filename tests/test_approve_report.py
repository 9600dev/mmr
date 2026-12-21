"""What `approve` tells its caller, at the CLI and at the helper. (G112, X08-D39)

``MMR.approve`` answers with one of a handful of outcomes - executed (with order
ids), a refusal that provably sent nothing, the reduction half of a position-
crossing order placed and its opening half refused, and two kinds of UNKNOWN (the
placement RPC timed out; anything else went wrong after placement began). The
order may be live in the last two.

Two layers then turn that into text for a person or an agent, and neither had a
test: ``_approve_one`` in the CLI (reports swapped - success printed for a failure
- passed every test) and ``MMRHelpers.approve`` (which adds its "MAY BE LIVE - do
NOT re-approve" banner; removing it passed every test).

Both layers decide by the WORDING of the error, and where that goes wrong today is
pinned by name ("today ..."), not endorsed:

* the CLI calls any failure whose text mentions leverage, margin or the risk gate
  "rejected by risk gate" - an UNKNOWN that mentions the margin check included;
* `approve --all` goes on to the next proposal after an UNKNOWN;
* the helper adds its banner when the words "timed out" occur, and only then.

What holds whatever the wording - and is stated for all outcomes - is that a
failure is never reported as an execution and its text always reaches the caller.
"""
from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from agent_surface_harness import (InProcessMmr, RecordingSdk, load_helpers, no_role_from_the_shell,  # noqa: F401
                                   nothing_leaves_the_process, outlives_its_budget, run_mmr)
from trader.common.reactivex import SuccessFail

# --------------------------------------------------------------------------- the outcomes MMR.approve produces

def _partial():
    result = SuccessFail.fail(error='PARTIAL: reduction of 300 submitted (order 1090); the opening remainder of '
                                    '200 was refused: require_proposal_approval')
    result.obj = {'reduction': {'status': 'SUBMITTED', 'order_ids': [1090], 'quantity': 300.0},
                  'opening': {'status': 'REFUSED', 'quantity': 200.0}}
    return result


OUTCOMES = {
    'executed': lambda: SuccessFail.success(obj=[1082, 1083]),
    'executed, no ids reported': lambda: SuccessFail.success(obj=None),
    'not pending': lambda: SuccessFail.fail(error='Proposal #3 is EXECUTED, not PENDING'),
    'never sent: sizing': lambda: SuccessFail.never_sent(error='No valid quantity or amount specified'),
    'never sent: the gate': lambda: SuccessFail.never_sent(
        error='Risk gate rejected: position concentration 14.2% exceeds 10.0%'),
    'never sent: leverage': lambda: SuccessFail.never_sent(
        error='leverage check failed: initMarginAfter could not be read - fail-closed'),
    'partial': _partial,
    'unknown: the RPC timed out': lambda: SuccessFail.fail(
        error=('Proposal #3: order submission timed out — status UNKNOWN. The order may be live on the broker. '
               'Left APPROVED (not FAILED); reconcile with `mmr orders` / `mmr portfolio` before re-approving. '
               '(RPC place_expressive_order timed out after 30s)'),
        exception=TimeoutError('RPC place_expressive_order timed out after 30s')),
    'unknown: the transport failed': lambda: SuccessFail.fail(
        error='UNKNOWN: proposal #3: trader_service closed the connection',
        exception=ConnectionError('trader_service closed the connection')),
    'unknown: the receipt was not recorded': lambda: SuccessFail.fail(
        error=('UNKNOWN: proposal #3: could not record the submission result; reconcile broker orders before '
               'retrying. (database is locked)')),
    'only an exception': lambda: SuccessFail.fail(exception=RuntimeError('proposal store unavailable')),
    'nothing at all': lambda: SuccessFail.fail(),
}
FAILURES = [name for name in OUTCOMES if not name.startswith('executed')]


def _approving(outcome, pending=()):
    store = SimpleNamespace(query=lambda status=None, limit=50: [SimpleNamespace(id=number) for number in pending],
                            get=lambda proposal_id: None)
    return RecordingSdk(approve=outcome, _proposal_store=lambda: store)


def _error_text(result) -> str:
    return str(result.error or result.exception or 'Unknown error')


# --------------------------------------------------------------------------- the CLI

@pytest.mark.parametrize('name', OUTCOMES)
def test_the_cli_reports_an_execution_only_for_an_execution(name):
    """Every outcome: the proposal is named; an execution lists its order ids and
    exits 0; a failure never reads as one, carries the SDK's text whole and exits 1."""
    outcome = OUTCOMES[name]()
    sdk = _approving(lambda proposal_id, approver_key=None: outcome)
    result = run_mmr(['approve', '3'], sdk)
    assert [(call.args, call.kwargs) for call in sdk.made('approve')] == [((3,), {'approver_key': None})]
    if outcome.is_success():
        assert f'Proposal #3 approved and submitted. Order IDs: {outcome.obj or []}' in result.flat
        assert result.returncode == 0
    else:
        assert 'approved and submitted' not in result.flat
        assert '#3' in result.flat and ' '.join(_error_text(outcome).split()) in result.flat
        assert result.returncode == 1


@pytest.mark.parametrize('name', OUTCOMES)
def test_in_json_mode_the_report_is_one_document_with_the_same_verdict(name):
    outcome = OUTCOMES[name]()
    result = run_mmr(['--json', 'approve', '3'], _approving(lambda proposal_id, approver_key=None: outcome))
    document = json.loads(result.stdout)
    assert document['success'] is outcome.is_success()
    assert result.returncode == (0 if outcome.is_success() else 1)
    if outcome.is_success():
        assert document['message'] == f'Proposal #3 approved and submitted. Order IDs: {outcome.obj or []}'
    else:
        assert document['message'].endswith(_error_text(outcome)) and '#3' in document['message']


_words = st.lists(st.text(alphabet='abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789#%$.,;()-_/=',
                          min_size=1, max_size=14), min_size=1, max_size=12).map(' '.join)


@settings(max_examples=150, deadline=None)
@given(text=_words, verdict=st.sampled_from(['', 'UNKNOWN: ', 'PARTIAL: ', 'DEFERRED: ']),
       never_sent=st.booleans(), proposal=st.integers(min_value=1, max_value=10**6))
def test_whatever_a_failure_says_it_is_printed_whole_and_never_as_an_execution(text, verdict, never_sent, proposal):
    """For ALL failure texts (plain words; see the bracket test below): what the SDK
    said is what is printed, behind the proposal's number, with a non-zero status."""
    error = verdict + text
    outcome = SuccessFail.never_sent(error=error) if never_sent else SuccessFail.fail(error=error)
    result = run_mmr(['approve', str(proposal)], _approving(lambda proposal_id, approver_key=None: outcome))
    assert error in result.flat and f'#{proposal}' in result.flat
    assert 'approved and submitted' not in result.flat and result.returncode == 1


# BUG-130 (found here as a WP-29 finding): print_status put the message inside console markup - a
# bracketed lower-case word in an error text was silently dropped from what was printed, and a "[/...]" in
# it (a path in brackets) raised MarkupError out of main(), so the error was replaced by a traceback.
@pytest.mark.parametrize('error', [
    'refused: [reduce-only] order would open exposure',
    'UNKNOWN: proposal #3: could not read [/home/trader/.local/share/mmr/data/mmr.duckdb]',
    'DEFERRED: SELL 300 not placed: all 300 held are reserved by working reductions [owned elsewhere]',
], ids=['a bracketed word', 'a path in brackets', 'a bracketed phrase'])
def test_brackets_in_a_failure_text_are_printed_like_any_other_character(error):
    """Text from the server, IB or an exception is data, not markup."""
    result = run_mmr(['approve', '3'], _approving(lambda proposal_id, approver_key=None: SuccessFail.fail(error=error)))
    assert error in result.flat and result.returncode == 1


def test_approve_without_a_number_asks_for_one_and_approves_nothing():
    sdk = _approving(lambda proposal_id, approver_key=None: SuccessFail.success(obj=[1]), pending=[3, 4])
    result = run_mmr(['approve'], sdk)
    assert sdk.made('approve') == [] and 'Specify a proposal ID or use --all' in result.flat and result.returncode == 1


@pytest.mark.parametrize('key', [None, 'k-out-of-band'])
def test_approve_all_approves_every_pending_proposal_in_order_with_the_key(key):
    """`--all`: each PENDING proposal once, in the store's order, each with the
    approver key that was given (or none). Reported one by one."""
    answers = {3: SuccessFail.success(obj=[1082]), 4: SuccessFail.never_sent(error='No valid quantity or amount '
                                                                                   'specified'),
               5: SuccessFail.success(obj=[1084, 1085])}
    sdk = _approving(lambda proposal_id, approver_key=None: answers[proposal_id], pending=[3, 4, 5])
    result = run_mmr(['approve', '--all', *(['--approver-key', key] if key else [])], sdk)
    assert [(call.args, call.kwargs) for call in sdk.made('approve')] == [
        ((3,), {'approver_key': key}), ((4,), {'approver_key': key}), ((5,), {'approver_key': key})]
    assert 'Approving 3 pending proposal(s)' in result.flat
    assert 'Proposal #3 approved and submitted. Order IDs: [1082]' in result.flat
    assert 'Approve #4 failed: No valid quantity or amount specified' in result.flat
    assert 'Proposal #5 approved and submitted. Order IDs: [1084, 1085]' in result.flat
    assert result.returncode == 1                        # one of the three failed


def test_approve_all_with_nothing_pending_says_so():
    sdk = _approving(lambda proposal_id, approver_key=None: SuccessFail.success(), pending=[])
    result = run_mmr(['approve', '--all'], sdk)
    assert sdk.made('approve') == [] and 'No pending proposals to approve' in result.flat and result.returncode == 0


def test_the_approver_key_on_the_command_line_reaches_the_sdk_for_one_proposal():
    sdk = _approving(lambda proposal_id, approver_key=None: SuccessFail.success(obj=[1082]))
    run_mmr(['approve', '7', '--approver-key', 'k-out-of-band'], sdk)
    assert [(call.args, call.kwargs) for call in sdk.made('approve')] == [((7,), {'approver_key': 'k-out-of-band'})]


@pytest.mark.parametrize('name,heading', [
    ('never sent: the gate', 'Proposal #3 rejected by risk gate: '),
    ('never sent: leverage', 'Proposal #3 rejected by risk gate: '),
    ('never sent: sizing', 'Approve #3 failed: '),
    ('not pending', 'Approve #3 failed: '),
    ('partial', 'Approve #3 failed: '),
    ('unknown: the RPC timed out', 'Approve #3 failed: '),
    ('unknown: the transport failed', 'Approve #3 failed: '),
])
def test_today_the_heading_is_chosen_by_the_words_in_the_error(name, heading):
    """TODAY: 'rejected by risk gate' for a text that mentions leverage, margin or the
    risk gate; 'failed' otherwise."""
    outcome = OUTCOMES[name]()
    result = run_mmr(['approve', '3'], _approving(lambda proposal_id, approver_key=None: outcome))
    assert heading + ' '.join(_error_text(outcome).split()) in result.flat


def test_today_an_unknown_that_mentions_the_margin_check_is_announced_as_a_rejection():
    """TODAY, and not endorsed (the skeptic's finding on X08-D39): the order may be
    live, and the line opens with 'rejected by risk gate'. The UNKNOWN itself still
    follows on the same line - that part is the property above."""
    unknown = ('UNKNOWN: approve intent proposal:3: RPC place_expressive_order did not answer (the server was '
               'inside its margin check); reconcile before retrying')
    result = run_mmr(['approve', '3'], _approving(lambda proposal_id, approver_key=None: SuccessFail.fail(error=unknown)))
    assert f'Proposal #3 rejected by risk gate: {unknown}' in result.flat and result.returncode == 1


def test_today_approve_all_goes_on_to_the_next_proposal_after_an_unknown():
    """TODAY, and not endorsed: #3's order may be live and unreconciled; #4 and #5 are
    approved all the same."""
    answers = {3: OUTCOMES['unknown: the transport failed'](), 4: SuccessFail.success(obj=[11]),
               5: SuccessFail.success(obj=[12])}
    sdk = _approving(lambda proposal_id, approver_key=None: answers[proposal_id], pending=[3, 4, 5])
    result = run_mmr(['approve', '--all'], sdk)
    assert [call.args for call in sdk.made('approve')] == [(3,), (4,), (5,)]
    assert 'Approve #3 failed: UNKNOWN: proposal #3' in result.flat and result.returncode == 1


# BUG-130, the other half. Until a report's words were printed as text, `approve --all` ENDED at a
# report the console could not print - a "[/...]" in it raised out of the loop - and the proposals after
# it were never approved. Printing the words is a report; going on past that proposal would place orders
# the command has never placed, which is not this repair's to decide. So the loop still ends there, and
# now says which proposals it left. Where it always went on - under --json, and after words the console
# merely cut - it goes on.
_A_CLOSING_TAG = 'UNKNOWN: proposal #3: could not read [/home/trader/.local/share/mmr/data/mmr.duckdb]'
_A_STYLE = 'DEFERRED: SELL 300 not placed: all 300 held are reserved by working reductions [owned elsewhere]'


def _three_pending(first):
    answers = {3: first, 4: SuccessFail.success(obj=[11]), 5: SuccessFail.success(obj=[12])}
    return _approving(lambda proposal_id, approver_key=None: answers[proposal_id], pending=[3, 4, 5])


def test_approve_all_still_ends_at_a_report_the_console_could_not_print_and_says_what_it_left():
    sdk = _three_pending(SuccessFail.fail(error=_A_CLOSING_TAG))
    result = run_mmr(['approve', '--all'], sdk)
    assert [call.args for call in sdk.made('approve')] == [(3,)]              # as before the words were printed
    assert f'Approve #3 failed: {_A_CLOSING_TAG}' in result.flat              # ... which they now are, whole
    assert 'approve --all stopped after proposal #3' in result.flat
    assert 'Not attempted: #4, #5' in result.flat
    assert 'Traceback' not in result.stdout + result.stderr and result.returncode == 1


def test_approve_all_ends_there_as_well_when_it_is_an_execution_whose_report_could_not_be_printed():
    """The order of #3 was placed and its report - the exit it replaced, in the
    server's words - raised: #4 and #5 were not approved then and are not now."""
    executed = SuccessFail.success(obj=[1082])
    executed.warnings = ['cancelled working STP SELL 300 (order 57) [/stop 57]']
    sdk = _three_pending(executed)
    result = run_mmr(['approve', '--all'], sdk)
    assert [call.args for call in sdk.made('approve')] == [(3,)]
    assert ('Proposal #3 approved and submitted. Order IDs: [1082]. Replaced: cancelled working STP SELL 300 '
            '(order 57) [/stop 57]') in result.flat
    assert 'Not attempted: #4, #5' in result.flat and result.returncode == 1


def test_under_json_approve_all_goes_on_past_those_words_as_it_always_did():
    """--json never printed through the console: every proposal is approved and
    each document carries its words as they are - no escape characters in them."""
    sdk = _three_pending(SuccessFail.fail(error=_A_CLOSING_TAG))
    result = run_mmr(['--json', 'approve', '--all'], sdk)
    assert [call.args for call in sdk.made('approve')] == [(3,), (4,), (5,)]
    document = json.loads(result.stdout)
    assert document['attempted'] == [3, 4, 5] and document['skipped'] == []
    assert document['unknown'] == [3]
    assert document['results'][0]['message'] == f'Approve #3 failed: {_A_CLOSING_TAG}'
    assert [r['success'] for r in document['results']] == [False, True, True]
    assert 'stopped' not in result.stdout and result.returncode == 1


def test_approve_all_goes_on_after_words_the_console_only_used_to_cut():
    """A bracketed lower-case phrase raised nothing: the loop went on, and goes on.
    What changed is that the phrase is printed."""
    sdk = _three_pending(SuccessFail.fail(error=_A_STYLE))
    result = run_mmr(['approve', '--all'], sdk)
    assert [call.args for call in sdk.made('approve')] == [(3,), (4,), (5,)]
    assert f'Approve #3 failed: {_A_STYLE}' in result.flat and 'stopped' not in result.flat
    assert 'Proposal #5 approved and submitted. Order IDs: [12]' in result.flat and result.returncode == 1


def test_approve_all_has_nothing_to_say_about_proposals_it_left_when_the_last_one_ends_it():
    answers = {3: SuccessFail.success(obj=[11]), 4: SuccessFail.fail(error=_A_CLOSING_TAG)}
    sdk = _approving(lambda proposal_id, approver_key=None: answers[proposal_id], pending=[3, 4])
    result = run_mmr(['approve', '--all'], sdk)
    assert [call.args for call in sdk.made('approve')] == [(3,), (4,)]
    assert f'Approve #4 failed: {_A_CLOSING_TAG}' in result.flat
    assert 'stopped' not in result.flat and 'Not attempted' not in result.flat and result.returncode == 1


_ANY_WORDS = st.text(alphabet=st.characters(min_codepoint=32, max_codepoint=126, exclude_characters=':'),
                     min_size=1, max_size=60).map(lambda words: ' '.join(words.split())).filter(bool)


def _failure_heading(words: str) -> str:
    """The sentence `approve` opens a failure with. The handler has two, and which
    one it uses is its own rule, older than this file and not changed by it: a
    text that names leverage, margin or the risk gate, in any case, is reported
    as a refusal by the risk gate."""
    named = any(key in words.lower() for key in ('leverage', 'margin', 'risk gate'))
    return 'Proposal #3 rejected by risk gate: ' if named else 'Approve #3 failed: '


@settings(max_examples=150, deadline=None)
@given(words=_ANY_WORDS)
@example('LEVERAGE')
@example('a margin [/call]')
def test_whatever_is_in_a_failure_text_brackets_and_backslashes_included_it_is_printed_as_it_is(words):
    """For ALL one-line texts (no ':', which the console reads as the start of a
    pictogram's name - NEW-WP-28-1, another finding): what the SDK said is what
    is printed, character for character, and the command fails. That holds under
    either of the handler's two opening sentences; the risk gate's is where a
    bracketed server text is most likely, so those texts are kept in, and two of
    them are always tried (Hypothesis does generate `LEVERAGE`: it takes string
    constants from the project's source)."""
    result = run_mmr(['approve', '3'], _approving(lambda proposal_id, approver_key=None: SuccessFail.fail(error=words)))
    assert f'{_failure_heading(words)}{words}' in result.flat and result.returncode == 1


# --------------------------------------------------------------------------- the helper

def _approved_through_the_helper(outcome, proposal: int = 3):
    """(what the agent was handed, the SDK the CLI asked, the commands the helper started)."""
    sdk = _approving(lambda proposal_id, approver_key=None: outcome)
    module, fake = load_helpers(respond=InProcessMmr(sdk))
    return asyncio.run(module.MMRHelpers.approve(proposal)), sdk, fake.runs


def _helper_answer(outcome_name: str, proposal: int = 3) -> str:
    return _approved_through_the_helper(OUTCOMES[outcome_name](), proposal)[0]


@pytest.mark.parametrize('name', OUTCOMES)
def test_whatever_the_outcome_the_helper_approves_once(name):
    """Every outcome, through the helper: ONE `approve 3` is started and the SDK is
    asked to approve that proposal ONCE - also when what came back says that the
    placement timed out and the order may be live. A helper that tries again has
    approved twice; after an UNKNOWN that is a second order."""
    _, sdk, runs = _approved_through_the_helper(OUTCOMES[name]())
    assert [run.cli_argv for run in runs] == [['approve', '3']]
    assert [(call.args, call.kwargs) for call in sdk.made('approve')] == [((3,), {'approver_key': None})]


@settings(max_examples=60, deadline=None)
@given(text=_words, verdict=st.sampled_from(['', 'UNKNOWN: ', 'PARTIAL: ', 'DEFERRED: ']),
       ending=st.sampled_from(['', ' (RPC place_expressive_order timed out after 30s)', ' - status UNKNOWN',
                               ' TIMED OUT', '; reconcile before retrying', '; retry']),
       never_sent=st.booleans(), proposal=st.integers(min_value=1, max_value=10**6))
def test_whatever_a_failure_says_the_helper_approves_once(text, verdict, ending, never_sent, proposal):
    """For ALL failure texts - the words the helper's banner is keyed on among them,
    and words that invite a retry: one command, one approval, and the text is in
    what the agent receives."""
    error = verdict + text + ending
    outcome = SuccessFail.never_sent(error=error) if never_sent else SuccessFail.fail(error=error)
    answer, sdk, runs = _approved_through_the_helper(outcome, proposal)
    assert [run.cli_argv for run in runs] == [['approve', str(proposal)]]
    assert [call.args for call in sdk.made('approve')] == [(proposal,)]
    assert error in ' '.join(answer.split())


@pytest.mark.parametrize('name', OUTCOMES)
def test_the_helper_hands_the_clis_report_to_the_agent(name):
    """Through the helper, every outcome: an execution reads as one; a failure never
    does, and the SDK's own text is in what the agent receives."""
    outcome = OUTCOMES[name]()
    answer = ' '.join(_helper_answer(name).split())
    if outcome.is_success():
        assert f'Proposal #3 approved and submitted. Order IDs: {outcome.obj or []}' in answer
        assert 'UNKNOWN' not in answer and 'MAY BE LIVE' not in answer
    else:
        assert 'approved and submitted' not in answer
        assert ' '.join(_error_text(outcome).split()) in answer


@pytest.mark.parametrize('name', ['unknown: the RPC timed out', 'unknown: the transport failed',
                                  'unknown: the receipt was not recorded'])
def test_an_unknown_outcome_reaches_the_agent_as_unknown(name):
    """Whichever UNKNOWN the SDK returned, the word is in what the agent reads (with
    the SDK's sentence around it: see the test above)."""
    assert 'UNKNOWN' in _helper_answer(name)


def test_the_documented_ambiguous_case_gets_the_banner():
    """The SDK's own placement timeout - the outcome its docstring calls ambiguous -
    comes back under the helper's banner: the order may be live, do not re-approve,
    and where to look."""
    answer = _helper_answer('unknown: the RPC timed out')
    assert answer.startswith('UNKNOWN: approve #3 did not return in time.')
    assert 'MAY BE LIVE' in answer and 'do NOT re-approve' in answer and '`proposals show 3`' in answer
    assert 'Left APPROVED (not FAILED)' in ' '.join(answer.split())          # the CLI's report follows, whole


def test_a_helper_budget_expiry_gets_the_same_banner():
    module, fake = load_helpers(respond=outlives_its_budget)
    answer = asyncio.run(module.MMRHelpers.approve(42))
    assert [run.cli_argv for run in fake.runs] == [['approve', '42']]         # asked once, and not again
    assert answer.startswith('UNKNOWN: approve #42 did not return in time.')
    assert 'MAY BE LIVE' in answer and 'do NOT re-approve' in answer and '`proposals show 42`' in answer


@pytest.mark.parametrize('name', ['never sent: sizing', 'never sent: the gate', 'not pending', 'partial'])
def test_an_answered_failure_gets_no_banner(name):
    """A failure the server answered is reported as what it is; crying UNKNOWN for
    every refusal would teach the agent to ignore the word."""
    answer = _helper_answer(name)
    assert 'MAY BE LIVE' not in answer and not answer.startswith('UNKNOWN')


def test_today_the_banner_depends_on_the_words_timed_out():
    """TODAY, and not endorsed: an UNKNOWN whose text does not contain "timed out"
    gets no banner (the word UNKNOWN still arrives, in the CLI's line), and a clean
    refusal whose text does contain it gets one."""
    assert 'MAY BE LIVE' not in _helper_answer('unknown: the transport failed')
    assert 'MAY BE LIVE' not in _helper_answer('unknown: the receipt was not recorded')
    refused = SuccessFail.never_sent(error='snapshot timed out before anything was sent (not submitted)')
    module, _ = load_helpers(respond=InProcessMmr(_approving(lambda proposal_id, approver_key=None: refused)))
    assert 'MAY BE LIVE' in asyncio.run(module.MMRHelpers.approve(3))


def test_the_helper_cannot_carry_an_approver_key_in_its_arguments():
    """`approve(proposal_id)` takes nothing else: an agent cannot put the out-of-band
    key on the command line through it (until 2026-12-20 skills/mmr-skill/SKILL.md
    showed a call with one; the skill now says that such a call raises TypeError).
    The key reaches the CLI through the environment or not at all."""
    module, fake = load_helpers()
    with pytest.raises(TypeError):
        asyncio.run(module.MMRHelpers.approve(42, approver_key='k-out-of-band'))
    assert fake.runs == []
