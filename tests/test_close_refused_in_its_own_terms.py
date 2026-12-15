"""A close that sent nothing because nothing is held says THAT - not "use propose -> approve".
(BUG-238; fix unit C71)

With ``require_proposal_approval`` on, `mmr close AIG` for a row of shares the broker no
longer holds is refused at the door - correctly - and the command printed the door's words
for a NEW trade after its own: "New trades must go through propose -> approve (see `mmr
propose` and `mmr approve`)". An operator who wanted to close and follows that advice
proposes and approves a SELL of shares the account does not hold: a short, by approval.

What holds now, in the command line (the handler's words are not changed - they are a plain
`buy` / `sell`'s):

1. `mmr close` and `close-all-positions` answer such a close in a close's own terms: nothing
   was sent, the size that was listed is not confirmed by the trader's own read of the
   position, where to compare, and that an order for it would open the other side. The
   trader's reason follows WITHOUT the advice for a new trade.
2. The failure flag, ``not_submitted`` and the exit status are what they were.
3. A plain `sell` refused at the same door keeps the door's whole text.
4. ``MMR.close_position`` carries the sentence beside its ``error`` (``nothing_to_close``).

Not built here, and why (handed back): the SDK's ``error`` itself still ends with the
trader's whole answer, advice included - tests/test_close_reduce_only.py pins that "the
server's own words are kept" in it.
"""
import json

import pytest

from agent_surface_harness import (AccountRpc, Holding, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from test_stale_portfolio_row_at_the_broker import STALE_AIG, _observe
from trader.common.reactivex import SuccessFail

F, T = 9599491, 37018770
BOOK = (Holding('F', F, 100.0, primary='NYSE', price=11.37, daily_pnl=5.0),
        Holding('T', T, -34.0, primary='NYSE', price=28.4, daily_pnl=-5.0))

# The handler's refusal of a direct order no share of which reduces, with the requirement on
# (trader/messaging/trader_service_api.py), sentence by sentence.
REJECTED_AT_THE_DOOR = 'Direct order rejected: require_proposal_approval is true.'
FOR_A_NEW_TRADE = ('New trades must go through propose → approve (see `mmr propose` and `mmr approve`). Orders that '
                   'reduce an existing position (closes, resize trims) are exempt automatically.')
MEANT_TO_REDUCE = ('If this order was meant to reduce a position: the trader read none that it reduces - the broker '
                   'reports none for this account, or IB has not reported it yet (in the moments after a fill); in '
                   'that case repeat the request as a new one.')
AT_THE_GATE = f'{REJECTED_AT_THE_DOOR} {FOR_A_NEW_TRADE} {MEANT_TO_REDUCE}'
AT_THE_LOCK = ('REJECTED: intent direct:0123: Opening exposure requires an approved proposal (this request '
               'carries no authority to open): no share of this order reduces the position held now')


def _in_a_closes_terms(symbol, listed, reason):
    return (f"{symbol} is no longer held (or the trader could not read the position): nothing was sent. The "
            f"{listed} that were listed are not confirmed by the trader's own read of the position (compare `mmr "
            f"positions`); with nothing held, an order for them would open the other side - it is not a trade to "
            f"put through a proposal. The trader answered: {reason}")


def _refused(error):
    def reply(**order):
        return SuccessFail.never_sent(error=error)
    return reply


def _json(result) -> dict:
    return json.loads(result.stdout[result.stdout.index('{'):])


def _advises_a_new_trade(text) -> bool:
    return any(advice in text for advice in ('propose → approve', '`mmr propose`', '`mmr approve`', 'New trades'))


# --------------------------------------------------------------------------- 1. the command

def test_close_refused_at_the_door_is_answered_in_a_closes_terms():
    result = run_mmr(['--json', 'close', 'F', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=_refused(AT_THE_GATE))))
    reply = _json(result)
    assert reply == {'success': False, 'message': 'Close F: failed — ' + _in_a_closes_terms(
        'F', '100', f'{REJECTED_AT_THE_DOOR} {MEANT_TO_REDUCE}')}
    assert not _advises_a_new_trade(reply['message']) and result.returncode == 1


def test_a_short_that_is_gone_names_the_size_that_was_listed():
    result = run_mmr(['close', 'T', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=_refused(AT_THE_GATE))))
    assert 'The 34 that were listed are not confirmed' in result.flat
    assert not _advises_a_new_trade(result.flat) and result.returncode == 1


def test_close_refused_at_the_split_keeps_the_traders_reason_whole():
    """The refusal under the order lock carries no advice: nothing is taken out of it."""
    result = run_mmr(['close', 'F', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=_refused(AT_THE_LOCK))))
    assert 'Close F: failed — ' + _in_a_closes_terms('F', '100', AT_THE_LOCK) in result.flat
    assert result.returncode == 1


def test_close_all_answers_each_such_row_in_a_closes_terms_and_goes_on():
    rpc = AccountRpc(BOOK, place_order_simple=lambda **order: (
        _refused(AT_THE_GATE)(**order) if int(order['contract'].conId) == F else SuccessFail.success(obj=None)))
    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))
    assert 'Close F: failed — ' + _in_a_closes_terms('F', '100', f'{REJECTED_AT_THE_DOOR} {MEANT_TO_REDUCE}') \
        in result.flat
    assert not _advises_a_new_trade(result.flat)
    assert 'Close T: submitted' in result.flat and len(rpc.made('place_order_simple')) == 2
    assert '1 of 2 position(s) NOT confirmed closed: F.' in result.flat and result.returncode == 1


@pytest.mark.parametrize('said', [
    'DEFERRED: SELL 100 of conId 9599491 not placed: all held are reserved by working reductions owned elsewhere',
    'UNKNOWN: order placement did not confirm within 26s; the order MAY have been placed. Do not resend',
    'SELL quantity must be positive, got 0.0',
], ids=['deferred', 'unknown', 'structural'])
def test_any_other_failure_is_printed_as_it_came(said):
    """Only "no share reduces" is a close of something that is not held."""
    def reply(**order):
        return SuccessFail.fail(error=said)

    sdk = sdk_over(AccountRpc(BOOK, place_order_simple=reply))
    assert not hasattr(sdk.close_position('F'), 'nothing_to_close')
    result = run_mmr(['close', 'F', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=reply)))
    assert f'Close F: failed — {said}' in result.flat and 'no longer held' not in result.flat


# --------------------------------------------------------------------------- 4. the SDK

def test_the_sdk_result_carries_the_sentence_beside_the_error_it_had():
    result = sdk_over(AccountRpc(BOOK, place_order_simple=_refused(AT_THE_GATE))).close_position('F')
    assert not result.is_success() and result.not_submitted is True
    assert result.nothing_to_close == _in_a_closes_terms('F', '100', f'{REJECTED_AT_THE_DOOR} {MEANT_TO_REDUCE}')
    # The error is the one it was (tests/test_close_reduce_only.py): the trader's words whole.
    assert result.error == ('F is no longer held (or the trader could not read the position): nothing was sent. '
                            f'The trader answered: {AT_THE_GATE}')


# --------------------------------------------------------------------------- through the real server

REQUIRED = dict(held=0, cache=[STALE_AIG], requirement=True)        # flat; the cache remembers 11 AIG


@pytest.mark.asyncio
async def test_the_stale_close_through_the_real_door_is_answered_in_a_closes_terms(tmp_path):
    """The real handler's own text, whatever it is today: the close is asked for and
    nothing is sent (as before); the reply fails (as before) and no longer tells the
    operator to propose and approve the order."""
    seen = await _observe(tmp_path, REQUIRED, ['close AIG --yes', lambda mmr: mmr.close_position('AIG')])
    assert seen.calls == [('place_order_simple', 'SELL', 11.0)] * 2
    assert seen.sent == [] and seen.working == []
    reply, result = seen.replies
    assert reply == {'success': False, 'message': 'Close AIG: failed — ' + _in_a_closes_terms(
        'AIG', '11', f'{REJECTED_AT_THE_DOOR} {MEANT_TO_REDUCE}')}
    assert not _advises_a_new_trade(reply['message'])
    assert not result.is_success() and result.not_submitted is True
    assert result.nothing_to_close == reply['message'][len('Close AIG: failed — '):]


@pytest.mark.asyncio
async def test_a_plain_sell_at_the_same_door_keeps_the_doors_whole_text(tmp_path):
    seen = await _observe(tmp_path, REQUIRED, ['sell AIG --quantity 11 --market'])
    assert seen.sent == []
    assert seen.replies[-1]['success'] is False and seen.replies[-1]['error'] == AT_THE_GATE
