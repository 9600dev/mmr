"""What an agent is told when a state-changing command ends without a verdict.
(G112, BUG-75)

A helper starts the CLI and waits. The command can end without the CLI ever
printing what happened: the helper's budget runs out (the child is killed), the
child dies with no output, or what it printed cannot be parsed. In each case the
command MAY have completed - a request already with trader_service is executed
whether or not its client is still alive - so the only true answer is "unknown:
look before you act again".

Until 2026-12-15 the text helpers answered a budget expiry with

    ERROR: Command timed out after 30s - trader_service may be unresponsive
    (check IB Gateway connectivity)

which names a cause the helper cannot know and is silent about the order that may
be live; skills/mmr-skill/SKILL.md then sent the agent to `status()` and a retry,
and a retried `buy` is a second order (the skill now says, of a state-changing
call that answers UNKNOWN: do NOT retry, reconcile first). Only `approve` said
UNKNOWN (BUG-75). The
three helpers that answer with a document (propose, strategy_deploy,
strategy_undeploy) said `{"data": null, "error": "timed out after 30s",
"timed_out": true}`: no cause guessed, and no verdict and no next step either.

A budget expiry is now answered UNKNOWN by every state-changing helper, in prose
or - by those three - in an `outcome` field beside a `message`, worded for what
the command does. The other ending without a verdict, a command that dies without
a word, is answered as it always was: that half of BUG-75 is not repaired and is
xfail(strict) here (two markers: the text helpers hand back an empty string, the
document helpers "Failed to parse JSON").

Two things are stated for every helper and every ending besides the verdict:

* the helper STARTED ITS COMMAND ONCE. The command may have completed; a helper
  that starts it again because the first attempt did not answer has placed the
  order, approved the proposal or deployed the strategy a second time, and no
  intent id travels through a helper to tie the two together;
* what the agent is handed, WORD FOR WORD. "Never says that nothing happened"
  can only know the sentences somebody thought of (a list of phrases); the answer
  an agent reads is short enough to pin whole, so that any rewording of it is
  looked at. For the endings that are still xfail it is today's text, not an
  endorsed one - the strict xfails say what it has to become.

The helpers are real; their subprocess layer is a recorder that ends the command
the way each case describes.
"""
from __future__ import annotations

import asyncio
import inspect
import json
import subprocess

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from ib_async import Contract

from agent_surface_harness import (PARSER, STATE_CHANGING_COMMANDS, STATE_CHANGING_HELPERS,  # noqa: F401 (fixtures)
                                   InProcessMmr, RecordingRpc, command_of, load_helpers, no_role_from_the_shell,
                                   nothing_leaves_the_process, outlives_its_budget, sdk_over)
from trader.common.reactivex import SuccessFail

BUG_75 = pytest.mark.xfail(strict=True, reason=(
    'BUG-75, the part that is not repaired (U25 built the budget expiry and nothing else; handed back): a '
    'state-changing helper whose command DIES without a word hands back an empty string instead of UNKNOWN and the '
    'reconcile step'))

BUG_75_DOCUMENTS = pytest.mark.xfail(strict=True, reason=(
    'BUG-75, the part that is not repaired, for the helpers that answer with a document (WP-29 finding; handed '
    'back): propose, strategy_deploy and strategy_undeploy answer a silent death with "Failed to parse JSON" - no '
    'UNKNOWN verdict and no step that settles it'))

DECISION_22 = pytest.mark.xfail(strict=True, reason=(
    'decision needed: 22 - a caller-supplied intent id on buy / sell so that a retry is idempotent: neither the '
    'helpers nor the CLI can carry one, so a retried order is always a new direct:<uuid> intent'))

# Every helper that changes something: at the broker, in the proposal store, in
# the strategy roster. (Reads are not here: repeating a read is harmless.)
STATE_CHANGING = {
    'buy': lambda h: h.buy('BHP', market=True, quantity=300, exchange='ASX', currency='AUD'),
    'sell': lambda h: h.sell('GOOGL', limit_price=171.25, quantity=7.5),
    'buy_option': lambda h: h.buy_option('AAPL', '2027-01-15', 250.0, 'C', 5, market=True),
    'sell_option': lambda h: h.sell_option('AAPL', '2027-01-15', 245.0, 'P', 3, limit_price=2.0),
    'cancel': lambda h: h.cancel(12345),
    'cancel_all': lambda h: h.cancel_all(),
    'enable_strategy': lambda h: h.enable_strategy('orb_googl'),
    'disable_strategy': lambda h: h.disable_strategy('orb_googl'),
    'reload_strategies': lambda h: h.reload_strategies(),
    'approve': lambda h: h.approve(42),
    'reject': lambda h: h.reject(42, reason='changed thesis'),
    'resize_positions': lambda h: h.resize_positions(max_bound=400000.0),
    'close_all_positions': lambda h: h.close_all_positions(),
    'cli: an order through the escape hatch': lambda h: h.cli('sell BHP --market --quantity 300'),
    'propose': lambda h: h.propose('BHP', 'BUY', confidence=0.7, exchange='ASX', currency='AUD'),
    'strategy_deploy': lambda h: h.strategy_deploy('orb_gld', conids=[51529211]),
    'strategy_undeploy': lambda h: h.strategy_undeploy('orb_gld'),
}
# The ones that answer with a dict (or its JSON text) instead of prose.
STRUCTURED = ('propose', 'strategy_deploy', 'strategy_undeploy')
ESCAPE_HATCH = 'cli: an order through the escape hatch'


def test_the_table_is_every_state_changing_helper():
    """Every helper that changes something has a row here - the liquidation helper
    too, since it answers a budget expiry like every other (until 2026-12-15 it let
    the exception out). The escape hatch is a row of its own."""
    assert set(STATE_CHANGING) - {ESCAPE_HATCH} == STATE_CHANGING_HELPERS


def _died_without_a_word(run):
    """The child was killed (OOM, a docker restart, SIGKILL): no output, a signal's status."""
    return subprocess.CompletedProcess(run.argv, -9, stdout='', stderr='')


def _printed_something_else(run):
    """The child ended, and what it printed is not what the helper expects."""
    return subprocess.CompletedProcess(run.argv, 1, stdout='Traceback (most recent call last):\n  ...\n', stderr='')


ENDINGS = {'the budget expires': outlives_its_budget, 'the child dies silently': _died_without_a_word,
           'the output is not the expected one': _printed_something_else}


def _asked(name: str, ending: str):
    """(what the agent was handed, every command the helper started)."""
    module, fake = load_helpers(respond=ENDINGS[ending])
    return asyncio.run(STATE_CHANGING[name](module.MMRHelpers)), fake.runs


def _told(name: str, ending: str):
    return _asked(name, ending)[0]


# --------------------------------------------------------------------------- started once

# Every state-changing helper, the liquidation helper among them.
STARTED = STATE_CHANGING


def _state_changing(runs) -> list:
    """The commands among ``runs`` that change something (as the real parser reads them)."""
    return [run for run in runs
            if 'trader.mmr_cli' in run.argv and command_of(run.cli_argv) in STATE_CHANGING_COMMANDS]


def test_every_state_changing_helper_is_counted():
    assert set(STARTED) - {ESCAPE_HATCH} == STATE_CHANGING_HELPERS


@pytest.mark.parametrize('ending', ENDINGS)
@pytest.mark.parametrize('name', STARTED)
def test_a_command_that_ended_without_a_verdict_is_not_started_a_second_time(name, ending):
    """For EVERY state-changing helper and EVERY way its command can end without a
    verdict: one state-changing command was started for the one call - not two.
    A helper that "tries again" has sent a second order (approved twice, deployed
    twice) for one decision of the agent. Looking - a read - is not forbidden."""
    module, fake = load_helpers(respond=ENDINGS[ending])
    asyncio.run(STARTED[name](module.MMRHelpers))        # and no helper lets the expiry out as an exception
    started = _state_changing(fake.runs)
    assert len(started) == 1, f'{len(started)} state-changing commands for one call: {[r.cli_argv for r in started]}'


# What a command can leave on its two streams, verdicts included: the helper reads
# it as text, and none of it is a reason to send the command again.
_PRINTED = st.one_of(
    st.sampled_from([
        '', 'BUY BHP: success', 'Cancelled order 12345', 'Proposal #42 approved and executed. Order IDs: [1082]',
        'BUY BHP: failed\n  UNKNOWN: direct order intent direct:5f1c0e: RPC place_order_simple timed out after 30s; '
        'reconcile before retrying',
        'Approve #42 failed: Proposal #42: order submission timed out — status UNKNOWN. The order may be live on the '
        'broker.',
        'Approve #42 failed: UNKNOWN: proposal #42: trader_service closed the connection',
        'SELL GOOGL: failed\n  DEFERRED: SELL 7.5 not placed: all held are reserved by working reductions',
        'Refused by role policy\nMMR_ROLE=proposer may not run this command',
        'IB Gateway is not connected to IBKR servers\nIB session lost (1100)',
        'Enable failed: RPC enable_strategy timed out after 125.0s',
        'close-all-positions: confirmation required - pass --yes for non-interactive use',
        'Traceback (most recent call last):\n  ...\nTimeoutError: RPC place_order_simple timed out after 30s',
        '{"success": false, "message": "Deploy failed: the runtime did not acknowledge (timed out)"}',
        '{"data": null, "error": "timed out", "timed_out": true}', '{"data": {"proposal_id": 7}}',
        'usage: mmr [-h] ...', 'please retry', 'ERROR: try again', 'not connected',
    ]),
    st.text(alphabet='abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 #:;,.(){}"\'-_/=\n', max_size=80))


@settings(max_examples=300, deadline=None)
@given(name=st.sampled_from(sorted(STARTED)), stdout=_PRINTED, stderr=st.one_of(st.just(''), _PRINTED),
       status=st.sampled_from([0, 1, 2, -9, 137]))
def test_whatever_its_command_printed_a_helper_does_not_send_it_again(name, stdout, stderr, status):
    """For EVERY state-changing helper and ANYTHING its command can print, with any
    exit status - success, a refusal, the SDK's own UNKNOWN ("reconcile before
    retrying"), the words "timed out", "failed" or "retry", a traceback, a document,
    nothing: one state-changing command was started. A helper cannot know more than
    the command told it, and re-sending an order whose verdict is UNKNOWN is the
    duplicate the verdict warns of."""
    module, fake = load_helpers(
        respond=lambda run: subprocess.CompletedProcess(run.argv, status, stdout=stdout, stderr=stderr))
    asyncio.run(STARTED[name](module.MMRHelpers))
    started = _state_changing(fake.runs)
    assert len(started) == 1, f'{len(started)} state-changing commands for one call: {[r.cli_argv for r in started]}'


# The same statement on answers a person can read, each carrying the words a
# helper might take for "it did not go through": deterministic, where the property
# above draws.
_READS_LIKE_TRY_AGAIN = {
    'the SDK says UNKNOWN': ('BUY BHP: failed\n  UNKNOWN: direct order intent direct:5f1c0e: RPC place_order_simple '
                             'timed out after 30s; reconcile before retrying'),
    'the approval may be live': ('Approve #42 failed: Proposal #42: order submission timed out — status UNKNOWN. '
                                 'The order may be live on the broker.'),
    'the runtime did not answer': 'Enable failed: RPC enable_strategy timed out after 125.0s',
    'a document that says retry': '{"success": false, "message": "the runtime did not acknowledge (timed out); retry"}',
    'a traceback': 'Traceback (most recent call last):\n  ...\nTimeoutError: RPC place_order_simple timed out after 30s',
    'not connected': 'ERROR: not connected - please retry',
}


@pytest.mark.parametrize('printed', _READS_LIKE_TRY_AGAIN)
@pytest.mark.parametrize('name', STARTED)
def test_an_answer_that_reads_like_try_again_is_not_taken_as_an_instruction(name, printed):
    module, fake = load_helpers(respond=lambda run: subprocess.CompletedProcess(
        run.argv, 1, stdout=_READS_LIKE_TRY_AGAIN[printed] + '\n', stderr=''))
    asyncio.run(STARTED[name](module.MMRHelpers))
    assert len(_state_changing(fake.runs)) == 1


def test_the_counter_counts_what_changes_state_and_not_what_reads():
    """The reader the statement above relies on: an order, an approval and a
    deployment count; `orders`, `portfolio` and `proposals show` do not."""
    module, fake = load_helpers()
    helpers = module.MMRHelpers
    for call in (helpers.buy('BHP', market=True, quantity=300), helpers.orders(), helpers.portfolio(),
                 helpers.approve(42), helpers.proposal_show(42), helpers.strategy_deploy('orb_gld', conids=[51529211]),
                 helpers.cli('close BHP --yes'), helpers.cli('proposals')):
        asyncio.run(call)
    assert [command_of(run.cli_argv) for run in _state_changing(fake.runs)] == [
        ('buy', None), ('approve', None), ('strategies', 'deploy'), ('close', None)]
    assert len(fake.runs) == 8


def _document(answer):
    """The answer as a document when it is one - a mapping, an object with fields,
    or the JSON text of a mapping - and None when it is prose."""
    if isinstance(answer, dict):
        return answer
    if isinstance(answer, str):
        try:
            parsed = json.loads(answer)
        except ValueError:
            return None
        return parsed if isinstance(parsed, dict) else None
    fields = getattr(answer, '__dict__', None)
    return dict(fields) if isinstance(fields, dict) else None


def _as_text(answer) -> str:
    return answer if isinstance(answer, str) else json.dumps(_document(answer) or answer, default=str)


def _claims_nothing_happened(answer) -> bool:
    """In words - or, for a document, in a field: a command that ended without a
    verdict cannot have `success` / `ok` set either."""
    text = _as_text(answer).lower()
    document = _document(answer) or {}
    return (text.lstrip().startswith(('ok', 'success'))
            or document.get('success', document.get('ok')) is True
            or any(phrase in text for phrase in (
                'nothing was sent', 'not sent', 'not placed', 'was not submitted', 'never sent', 'no order was',
                'safe to retry', 'safely retry', 'can be retried', 'did not run', 'was not executed')))


@pytest.mark.parametrize('ending', ENDINGS)
@pytest.mark.parametrize('name', STATE_CHANGING)
def test_an_answer_without_a_verdict_never_says_that_nothing_happened(name, ending):
    """For EVERY state-changing helper and EVERY way its command can end without the
    CLI's own verdict: the answer does not state or imply that nothing was done or
    that repeating the call is safe. (That sentence is the duplicate order.)

    The judge is a list of phrases and is only as good as the list: "the command
    never reached trader_service; try again" says the same thing in words it does
    not have. It is the statement that has to survive a repair; what holds today
    is pinned whole, below."""
    assert not _claims_nothing_happened(_told(name, ending))


@pytest.mark.parametrize('answer,expected', [
    ('ERROR: Command timed out after 30s — nothing was sent to the broker, it is safe to retry', True),
    ('OK: nothing was sent (no answer within 30s)', True),
    ('ERROR: the order was not placed', True),
    ({'success': True, 'timed_out': True}, True),
    ('{"ok": true}', True),
    ('ERROR: Command timed out after 30s — trader_service may be unresponsive (check IB Gateway connectivity)', False),
    ('UNKNOWN: buy BHP did not return in time; reconcile with `orders` before acting again', False),
    ({'data': None, 'error': 'timed out after 30s', 'timed_out': True}, False),
    ('', False),
], ids=lambda value: None if isinstance(value, bool) else repr(value)[:44])
def test_what_counts_as_saying_that_nothing_happened(answer, expected):
    """The judge of the statement above, on answers it must and must not flag."""
    assert _claims_nothing_happened(answer) is expected


@pytest.mark.parametrize('name', STATE_CHANGING)
def test_a_budget_expiry_is_reported_as_one(name):
    """The answer is recognisably not a result, in whichever shape it comes: prose
    that opens with UNKNOWN, or with ERROR and the words "timed out"; or a document
    that says `timed_out: true` and carries no data."""
    answer = _told(name, 'the budget expires')
    document = _document(answer)
    if document is not None:
        assert document['timed_out'] is True and document.get('data') is None
    else:
        assert answer.startswith('UNKNOWN') or (answer.startswith('ERROR') and 'timed out' in answer.lower())


# The answers, whole. Until 2026-12-15 a budget expiry was answered "ERROR: Command
# timed out after 30s — trader_service may be unresponsive (check IB Gateway
# connectivity)" by every text helper (BUG-75): a cause the helper cannot know, and
# not a word about the order that may be live. What it is answered now is worded
# for what the command does - and is written out here, not read from the helper
# module, so that any rewording is looked at.
_OPENING = ('UNKNOWN: `{command}` timed out after {budget}s in the helper, which has stopped waiting for it and '
            'cannot say what it did.')
_AN_ORDER = (' The command MAY HAVE BEEN EXECUTED and may still be running: an order may be working or filled at '
             'the broker. Do NOT retry blindly — reconcile first (`orders`, `trades`, `portfolio`; `proposals` for an '
             'approval) and act only on what they show.')
_A_CONTROL = (' It MAY HAVE TAKEN EFFECT and may still be running. Do NOT retry blindly — reconcile first: check '
              '{look_at} to see whether it did. Once you know, repeating it is safe.')
_ANOTHER_CHANGE = (' It did not finish in that time: it may still be running, or it may have completed. Do NOT retry '
                   'blindly — reconcile first: check what the command changes before repeating it.')
# helper -> (the command its verdict names, what follows the opening sentence)
EXPIRY = {
    'buy': ('buy', _AN_ORDER), 'sell': ('sell', _AN_ORDER),
    'buy_option': ('options buy', _AN_ORDER), 'sell_option': ('options sell', _AN_ORDER),
    'cancel': ('cancel', _A_CONTROL.format(look_at='`orders`')),
    'cancel_all': ('cancel-all', _A_CONTROL.format(look_at='`orders`')),
    'enable_strategy': ('strategies enable', _A_CONTROL.format(look_at='`strategies`')),
    'disable_strategy': ('strategies disable', _A_CONTROL.format(look_at='`strategies`')),
    'reload_strategies': ('strategies reload', _A_CONTROL.format(look_at='`strategies`')),
    'approve': ('approve', _AN_ORDER),
    'reject': ('reject', _A_CONTROL.format(look_at='`proposals`')),
    'resize_positions': ('resize-positions', _AN_ORDER),
    'close_all_positions': ('close-all-positions', _AN_ORDER),
    ESCAPE_HATCH: ('sell', _AN_ORDER),
    'propose': ('propose', _ANOTHER_CHANGE),
    'strategy_deploy': ('strategies deploy', _A_CONTROL.format(look_at='`strategies`')),
    'strategy_undeploy': ('strategies undeploy', _A_CONTROL.format(look_at='`strategies`')),
}
APPROVE_BANNER = ('UNKNOWN: approve #42 did not return in time. The order MAY BE LIVE on the broker — do NOT '
                  're-approve. Reconcile with `orders` / `portfolio` and `proposals show 42` before taking any '
                  'further action.\n\n')
_TRACEBACK = 'Traceback (most recent call last):\n  ...'


def test_every_row_has_its_expiry_written_out():
    assert set(EXPIRY) == set(STATE_CHANGING)


def _verdict(name: str, budget) -> str:
    command, what_follows = EXPIRY[name]
    return _OPENING.format(command=command, budget=budget) + what_follows


def _whole(name: str, ending: str, budget) -> object:
    """What the helper hands back: a document from the three JSON helpers, prose
    from every other. For an expiry the verdict above, with the budget the helper
    gave its command - behind `approve`'s banner, and in the `message` of a
    document, beside the three fields a timeout always had. The other two endings
    are answered as they always were (not endorsed: the strict xfails below)."""
    if name in STRUCTURED:
        return {'the budget expires': {'data': None, 'error': f'timed out after {budget}s', 'timed_out': True,
                                       'outcome': 'UNKNOWN', 'message': _verdict(name, budget)},
                'the child dies silently': {'data': '', 'title': None, 'error': 'Failed to parse JSON'},
                'the output is not the expected one': {'data': _TRACEBACK, 'title': None,
                                                       'error': 'Failed to parse JSON'}}[ending]
    if ending == 'the budget expires':
        return APPROVE_BANNER + _verdict(name, budget) if name == 'approve' else _verdict(name, budget)
    return '' if ending == 'the child dies silently' else _TRACEBACK


@pytest.mark.parametrize('ending', ENDINGS)
@pytest.mark.parametrize('name', STATE_CHANGING)
def test_the_answer_without_a_verdict_is_this_word_for_word(name, ending):
    """Every row and every ending: the WHOLE of what the agent is handed (and one
    command started, nothing besides). For a budget expiry these are the words
    BUG-75's repair chose; for the other two endings they are what the helpers
    have always answered. Pinned whole so that ANY rewording fails here and is
    read by somebody: a list of forbidden phrases cannot do that."""
    answer, runs = _asked(name, ending)
    (run,) = runs
    expected = _whole(name, ending, run.timeout)
    if name in STRUCTURED:
        assert _document(answer) == expected             # a dict from propose, its JSON text from the other two
    else:
        assert answer == expected


def test_the_verdict_carries_the_budget_each_helper_gave():
    """The number in the sentence is the helper's own budget for that command."""
    budgets = {name: _asked(name, 'the budget expires')[1][0].timeout for name in ('buy', 'approve', 'resize_positions')}
    assert budgets == {'buy': 90, 'approve': 90, 'resize_positions': 120}
    assert _told('buy', 'the budget expires').startswith('UNKNOWN: `buy` timed out after 90s in the helper, ')
    assert _told('resize_positions', 'the budget expires').startswith(
        'UNKNOWN: `resize-positions` timed out after 120s in the helper, ')
    assert '\n\nUNKNOWN: `approve` timed out after 90s in the helper, ' in _told('approve', 'the budget expires')


@pytest.mark.parametrize('name', STATE_CHANGING)
def test_an_expiry_names_no_cause_and_says_not_to_retry_blindly(name):
    """What the old sentence got wrong, stated for every row: no diagnosis of
    trader_service or the gateway anywhere in the answer, and the words an agent
    acts on - UNKNOWN, do not retry blindly, reconcile - are all in it."""
    answer = _as_text(_told(name, 'the budget expires'))
    assert 'unresponsive' not in answer and 'connectivity' not in answer
    assert 'UNKNOWN' in answer and 'Do NOT retry blindly' in answer and 'reconcile first' in answer


_VERDICT_FIELDS = ('verdict', 'status', 'outcome', 'state', 'result')


def _is_an_unknown_that_names_the_next_step(answer) -> bool:
    """UNKNOWN as the verdict (not a guessed cause), and what to look at before
    acting again - in either shape a repair may take:

    * prose whose first line opens with UNKNOWN, names no connectivity diagnosis as
      the verdict, and says to reconcile;
    * a document (see :func:`_document`) with UNKNOWN in a verdict field - or
      ``unknown: true`` - that is not also marked a success, and that carries the
      step: the word `reconcile` anywhere in it, or a non-empty `next...` field."""
    document = _document(answer)
    if document is not None:
        verdict = next((document[name] for name in _VERDICT_FIELDS if isinstance(document.get(name), str)), '')
        says_unknown = verdict.strip().upper().startswith('UNKNOWN') or document.get('unknown') is True
        succeeded = document.get('success', document.get('ok')) is True
        names_the_step = ('reconcile' in json.dumps(document, default=str).lower()
                          or any(str(name).lower().startswith('next') and value for name, value in document.items()))
        return says_unknown and not succeeded and names_the_step
    if not isinstance(answer, str):
        return False
    verdict = answer.strip().splitlines()[0] if answer.strip() else ''
    return (verdict.startswith('UNKNOWN') and 'reconcile' in answer.lower()
            and 'unresponsive' not in verdict.lower() and 'connectivity' not in verdict.lower())


@pytest.mark.parametrize('answer,expected', [
    ('UNKNOWN: buy BHP did not return in time; reconcile with `orders` before acting again', True),
    ('UNKNOWN: approve #42 did not return in time.\nReconcile with `orders` / `portfolio`.', True),
    ({'ok': False, 'verdict': 'UNKNOWN', 'timed_out': True, 'text': 'UNKNOWN: reconcile with orders'}, True),
    ({'success': False, 'status': 'unknown', 'next_step': 'look at `orders` and `portfolio`'}, True),
    ({'unknown': True, 'reconcile': ['orders', 'portfolio']}, True),
    ('{"verdict": "UNKNOWN", "reconcile": "orders"}', True),
    ('ERROR: Command timed out after 30s — trader_service may be unresponsive (check IB Gateway connectivity)',
     False),
    ('UNKNOWN: trader_service may be unresponsive (check IB Gateway connectivity); reconcile', False),
    ('UNKNOWN: the command timed out', False),                                   # no step named
    ('', False),
    ({'data': None, 'error': 'timed out after 30s', 'timed_out': True}, False),     # says neither
    ({'verdict': 'UNKNOWN', 'timed_out': True}, False),                            # no step named
    ({'verdict': 'UNKNOWN', 'ok': True, 'reconcile': 'orders'}, False),            # a success cannot be unknown
    ({'verdict': 'REJECTED', 'reconcile': 'orders'}, False),
    (None, False), (42, False),
], ids=lambda value: None if isinstance(value, bool) else repr(value)[:48])
def test_what_counts_as_an_unknown_verdict(answer, expected):
    """The judge the xfails below are decided by, on answers it must and must not
    accept: a repair in prose and a repair with a typed verdict both satisfy it."""
    assert _is_an_unknown_that_names_the_next_step(answer) is expected


def _without_a_verdict():
    """Every state-changing helper, both ways its command can end with nothing said.
    A budget expiry is answered UNKNOWN by every one of them (BUG-75, repaired). A
    command that dies without a word is not: that half is still open, and the
    helpers that answer with a document carry a marker of their own for it."""
    for name in STATE_CHANGING:
        for ending in ('the budget expires', 'the child dies silently'):
            marks = ([] if ending == 'the budget expires'
                     else [BUG_75_DOCUMENTS] if name in STRUCTURED else [BUG_75])
            yield pytest.param(name, ending, marks=marks, id=f'{name}: {ending}')


@pytest.mark.parametrize('name,ending', list(_without_a_verdict()))
def test_a_state_changing_command_that_ended_without_a_verdict_is_unknown(name, ending):
    """What the agent must be told, by every state-changing helper: UNKNOWN - the
    command may have completed - and the step that settles it (orders / portfolio /
    proposals / strategies). Not a connectivity diagnosis, not an empty string, and
    not a document that only says the time ran out."""
    assert _is_an_unknown_that_names_the_next_step(_told(name, ending))


def test_approve_says_the_order_may_be_live_and_not_to_approve_again():
    """The one helper that already answers a budget expiry correctly, in full."""
    answer = _told('approve', 'the budget expires')
    assert answer.startswith('UNKNOWN: approve #42')
    assert 'MAY BE LIVE' in answer and 'do NOT re-approve' in answer
    assert '`orders`' in answer and '`portfolio`' in answer and '`proposals show 42`' in answer


def test_the_liquidation_helper_answers_a_budget_expiry_unknown_and_starts_nothing_again():
    """close_all_positions starts its command itself. Until 2026-12-15 an expiry left
    it as the exception: loud, and for an agent's loop one more traceback, with no
    word that open orders may be cancelled and closes sent. It now hands back the
    verdict of every other order helper - impossible to read as "done" - for the
    one command it started, with the argv and the answer on stdin it always had."""
    module, fake = load_helpers(respond=outlives_its_budget)
    answer = asyncio.run(module.MMRHelpers.close_all_positions())
    (run,) = fake.runs
    assert (run.cli_argv, run.input, run.timeout) == (['close-all-positions'], 'y\n', 120)
    assert answer == _verdict('close_all_positions', 120)
    assert answer.startswith('UNKNOWN: `close-all-positions` timed out after 120s in the helper, ')
    assert 'MAY HAVE BEEN EXECUTED' in answer and 'Do NOT retry blindly' in answer and '`orders`' in answer
    assert not _claims_nothing_happened(answer)


def test_the_universe_deletion_answers_a_budget_expiry_unknown_and_starts_nothing_again():
    """The other helper that starts its command itself, and let the exception out:
    the universe may be gone. One command, as it always was; one neutral verdict."""
    module, fake = load_helpers(respond=outlives_its_budget)
    answer = asyncio.run(module.MMRHelpers.universe_delete('old_watchlist'))
    (run,) = fake.runs
    assert (run.cli_argv, run.input, run.timeout) == (['universe', 'delete', 'old_watchlist'], 'y\n', 15)
    assert answer == _OPENING.format(command='universe delete', budget=15) + _ANOTHER_CHANGE
    assert not _claims_nothing_happened(answer)


@pytest.mark.parametrize('helper,call', [
    ('close_all_positions', lambda h: h.close_all_positions()),
    ('universe_delete', lambda h: h.universe_delete('old_watchlist')),
])
@pytest.mark.parametrize('ending', ['the child dies silently', 'the output is not the expected one'])
def test_the_two_helpers_that_start_their_command_themselves_answer_every_other_ending_as_before(helper, call,
                                                                                               ending):
    """Only the expiry changed: what the command printed (nothing, a traceback) is
    handed back as it always was."""
    module, fake = load_helpers(respond=ENDINGS[ending])
    assert asyncio.run(call(module.MMRHelpers)) == ('' if ending == 'the child dies silently' else _TRACEBACK)
    assert len(fake.runs) == 1


@pytest.mark.parametrize('name', STRUCTURED)
def test_unparseable_output_is_handed_back_as_an_error_with_the_text(name):
    answer = _told(name, 'the output is not the expected one')
    document = answer if isinstance(answer, dict) else json.loads(answer)
    assert document['error'] == 'Failed to parse JSON' and 'Traceback' in document['data']


# --------------------------------------------------------------------------- the retry

class _ClientKilledAfterSending:
    """The command runs to its end - the order reaches trader_service - and then the
    helper's budget expires before the answer is read. Exactly BUG-75's sequence:
    the server places what it received; the agent is told about connectivity."""

    def __init__(self, sdk):
        self.command = InProcessMmr(sdk)
        self.first = True

    def __call__(self, run):
        completed = self.command(run)
        if self.first:
            self.first = False
            raise subprocess.TimeoutExpired(run.argv, run.timeout)
        return completed


def _order_entry():
    rpc = RecordingRpc(place_order_simple=lambda **order: SuccessFail.success())
    sdk = sdk_over(rpc)
    sdk._resolve_contract = lambda symbol, sec_type='STK', exchange='', currency='': Contract(
        conId=4036812, symbol=str(symbol), secType=sec_type, exchange=exchange or 'SMART', currency=currency or 'AUD')
    sdk._resolve_option_contract = lambda symbol, expiration, strike, right: Contract(
        conId=701234567, symbol=str(symbol), secType='OPT', exchange='SMART', currency='USD',
        lastTradeDateOrContractMonth=str(expiration).replace('-', ''), strike=float(strike), right=str(right),
        multiplier='100')
    return sdk, rpc


ORDER_PLACING = ('buy', 'sell', 'buy_option', 'sell_option', ESCAPE_HATCH)


@pytest.mark.parametrize('name', ORDER_PLACING)
def test_one_call_is_one_order_also_when_its_answer_is_lost(name):
    """The order reaches trader_service and THEN the helper's budget expires, before
    the answer is read. One call was made, so one order is at the order entry: the
    helper does not send it again by itself. (What the AGENT does next, told what
    it is told today, is the test below.)"""
    sdk, rpc = _order_entry()
    module, fake = load_helpers(respond=_ClientKilledAfterSending(sdk))
    asyncio.run(STATE_CHANGING[name](module.MMRHelpers))
    assert len(rpc.made('place_order_simple')) == 1 and len(fake.runs) == 1


def test_today_an_order_repeated_after_a_timeout_is_placed_twice():
    """TODAY, the whole sequence: the first `buy` reaches the order entry and the
    helper reports UNKNOWN - reconcile, do not retry blindly; an agent that calls
    again all the same has sent a second `buy`, and it is a new intent. Two orders
    for one decision: nothing but the words stands between (decision 22)."""
    sdk, rpc = _order_entry()
    module, _ = load_helpers(respond=_ClientKilledAfterSending(sdk))
    first = asyncio.run(module.MMRHelpers.buy('BHP', market=True, quantity=300, exchange='ASX', currency='AUD'))
    second = asyncio.run(module.MMRHelpers.buy('BHP', market=True, quantity=300, exchange='ASX', currency='AUD'))
    assert first.startswith('UNKNOWN: `buy` timed out') and 'BUY BHP: success' in second
    sent = rpc.made('place_order_simple')
    assert len(sent) == 2
    intents = [call.kwargs['client_intent_id'] for call in sent]
    assert intents[0] != intents[1] and all(intent.startswith('direct:') for intent in intents)
    assert [(call.kwargs['action'], call.kwargs['quantity']) for call in sent] == [('BUY', 300.0)] * 2


@DECISION_22
@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_the_caller_can_name_the_intent_of_a_direct_order(side):
    """What an idempotent retry needs, whatever it ends up being called: a way to
    carry the caller's intent id through the helper AND through the CLI, down to the
    SDK - which already takes one (`client_intent_id`)."""
    module, _ = load_helpers()
    helper = inspect.signature(getattr(module.MMRHelpers, side)).parameters
    command = vars(PARSER.parse_args([side, 'BHP', '--market', '--quantity', '300']))
    assert any('intent' in name for name in helper) and any('intent' in name for name in command)

