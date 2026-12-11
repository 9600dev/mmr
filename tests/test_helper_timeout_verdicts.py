"""What an agent is told when a state-changing command ends without a verdict.
(G112, BUG-75)

A helper starts the CLI and waits. The command can end without the CLI ever
printing what happened: the helper's budget runs out (the child is killed), the
child dies with no output, or what it printed cannot be parsed. In each case the
command MAY have completed - a request already with trader_service is executed
whether or not its client is still alive - so the only true answer is "unknown:
look before you act again".

Today the text helpers answer a budget expiry with

    ERROR: Command timed out after 30s - trader_service may be unresponsive
    (check IB Gateway connectivity)

which names a cause the helper cannot know and is silent about the order that may
be live; skills/mmr-skill/SKILL.md then sends the agent to `status()` and a retry,
and a retried `buy` is a second order. Only `approve` says UNKNOWN (BUG-75).

The three helpers that answer with a document (propose, strategy_deploy,
strategy_undeploy) say `{"data": null, "error": "timed out after 30s",
"timed_out": true}`: no cause is guessed, and no verdict and no next step are
given either. That is not the text BUG-75 registers, so it is xfail(strict)
under a marker of its own. (Repeating these three does less harm than repeating
an order: a second PENDING proposal, or a refusal by the CLI.)

What a repair looks like is not this file's to decide: UNKNOWN in prose (as
`approve` does today) or a typed verdict in place of prose (what the plan
announces for the helpers). The judge below accepts either, so the strict xfails
expire under both.

The helpers are real; their subprocess layer is a recorder that ends the command
the way each case describes.
"""
from __future__ import annotations

import asyncio
import inspect
import json
import subprocess

import pytest

from agent_surface_harness import (PARSER, STATE_CHANGING_HELPERS, InProcessMmr, RecordingRpc,  # noqa: F401 (fixtures)
                                   load_helpers, no_role_from_the_shell, nothing_leaves_the_process,
                                   outlives_its_budget, sdk_over)
from trader.common.reactivex import SuccessFail

BUG_75 = pytest.mark.xfail(strict=True, reason=(
    'BUG-75: a state-changing helper whose command ends without a verdict reports "trader_service may be '
    'unresponsive (check IB Gateway connectivity)" (or nothing at all) instead of UNKNOWN and the reconcile step'))

BUG_75_DOCUMENTS = pytest.mark.xfail(strict=True, reason=(
    'BUG-75, for the helpers that answer with a document (WP-29 finding): propose, strategy_deploy and '
    'strategy_undeploy answer a budget expiry with a bare `timed_out: true` and a silent death with "Failed to '
    'parse JSON" - no UNKNOWN verdict and no step that settles it'))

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
    'cli: an order through the escape hatch': lambda h: h.cli('sell BHP --market --quantity 300'),
    'propose': lambda h: h.propose('BHP', 'BUY', confidence=0.7, exchange='ASX', currency='AUD'),
    'strategy_deploy': lambda h: h.strategy_deploy('orb_gld', conids=[51529211]),
    'strategy_undeploy': lambda h: h.strategy_undeploy('orb_gld'),
}
# The ones that answer with a dict (or its JSON text) instead of prose.
STRUCTURED = ('propose', 'strategy_deploy', 'strategy_undeploy')
ESCAPE_HATCH = 'cli: an order through the escape hatch'


def test_the_table_is_every_state_changing_helper():
    """Every helper that changes something has a row here. The liquidation helper is
    the one exception, and only because it does not ANSWER a budget expiry: it
    raises (pinned below). The escape hatch is a row of its own."""
    assert set(STATE_CHANGING) - {ESCAPE_HATCH} == STATE_CHANGING_HELPERS - {'close_all_positions'}


def _died_without_a_word(run):
    """The child was killed (OOM, a docker restart, SIGKILL): no output, a signal's status."""
    return subprocess.CompletedProcess(run.argv, -9, stdout='', stderr='')


def _printed_something_else(run):
    """The child ended, and what it printed is not what the helper expects."""
    return subprocess.CompletedProcess(run.argv, 1, stdout='Traceback (most recent call last):\n  ...\n', stderr='')


ENDINGS = {'the budget expires': outlives_its_budget, 'the child dies silently': _died_without_a_word,
           'the output is not the expected one': _printed_something_else}


def _told(name: str, ending: str):
    module, _ = load_helpers(respond=ENDINGS[ending])
    return asyncio.run(STATE_CHANGING[name](module.MMRHelpers))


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
    that repeating the call is safe. (That sentence is the duplicate order.)"""
    assert not _claims_nothing_happened(_told(name, ending))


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


@pytest.mark.parametrize('name', STATE_CHANGING)
def test_today_a_budget_expiry_is_prose_from_a_text_helper_and_this_document_from_a_json_helper(name):
    """TODAY's two shapes, by name. (A typed verdict for the text helpers is what the
    plan announces; the statements above and below hold for either.)"""
    answer = _told(name, 'the budget expires')
    if name in STRUCTURED:
        assert _document(answer) == {'data': None, 'error': 'timed out after 30s', 'timed_out': True}
    else:
        assert isinstance(answer, str) and _document(answer) is None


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
    `approve` on a budget expiry is the one case that is right today. The helpers
    that answer with a document carry a marker of their own: their timeout answer
    names no connectivity problem (BUG-75 as registered) - it names nothing at all."""
    for name in STATE_CHANGING:
        for ending in ('the budget expires', 'the child dies silently'):
            marks = ([] if (name, ending) == ('approve', 'the budget expires')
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


def test_the_liquidation_helper_does_not_swallow_a_budget_expiry():
    """close_all_positions starts its command itself: an expiry leaves it as the
    exception. Loud, and impossible to read as "done"."""
    module, _ = load_helpers(respond=outlives_its_budget)
    with pytest.raises(subprocess.TimeoutExpired):
        asyncio.run(module.MMRHelpers.close_all_positions())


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
    from ib_async import Contract
    rpc = RecordingRpc(place_order_simple=lambda **order: SuccessFail.success())
    sdk = sdk_over(rpc)
    sdk._resolve_contract = lambda symbol, sec_type='STK', exchange='', currency='': Contract(
        conId=4036812, symbol=str(symbol), secType=sec_type, exchange=exchange or 'SMART', currency=currency or 'AUD')
    return sdk, rpc


def test_today_an_order_repeated_after_a_timeout_is_placed_twice():
    """TODAY, the whole sequence: the first `buy` reaches the order entry and the
    helper reports a timeout; the agent, told nothing about a possible order, calls
    again; the second `buy` is a new intent. Two orders for one decision."""
    sdk, rpc = _order_entry()
    module, _ = load_helpers(respond=_ClientKilledAfterSending(sdk))
    first = asyncio.run(module.MMRHelpers.buy('BHP', market=True, quantity=300, exchange='ASX', currency='AUD'))
    second = asyncio.run(module.MMRHelpers.buy('BHP', market=True, quantity=300, exchange='ASX', currency='AUD'))
    assert first.startswith('ERROR: Command timed out') and 'BUY BHP: success' in second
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

