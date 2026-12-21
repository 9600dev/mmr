"""A close that found nothing left to close says so in plain words.

Found on the paper stack on 2026-12-21: two ``mmr close WDS`` asked at the
same instant. One sold the 30 shares. The other was answered

    Close WDS: failed — RETRYABLE: intent simple:<id>: UNKNOWN: reduction
    already filled or reserved; reconcile intent

which was the right decision - exactly one SELL reached the broker, no short
was opened - in words that tell an operator neither what happened nor what to
do: nothing in them says that the position was already being closed.

The trader's sentence is not changed (requests are filed by its words, and a
dozen tests hold it): the command line adds what it means after it, for
``close`` and for ``close-all-positions``, which print a failed close through
the same function. No order is sent, withheld or sized differently, and the
exit status is the failure it was.
"""
from __future__ import annotations

import inspect
import json
from types import SimpleNamespace

import pytest

from agent_surface_harness import (AccountRpc, Holding, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from trader import mmr_cli
from trader.common.reactivex import SuccessFail
from trader.trading import executioner

WDS = 564155292
BOOK = (Holding('WDS', WDS, 30.0, primary='ASX', price=32.05, daily_pnl=1.0),)

AS_FOUND = ('RETRYABLE: intent simple:de9bcbcaffd748c8b4cfeb134d804653: '
            'UNKNOWN: reduction already filled or reserved; reconcile intent')


def _nothing_left(**order):
    return SuccessFail.fail(error=AS_FOUND)


def _reply(error, **more):
    return SimpleNamespace(error=error, nothing_to_close=None, **more)


# --------------------------------------------------------------------------- the words

def test_the_traders_sentence_is_kept_and_what_it_means_follows_it():
    words = mmr_cli._close_failure_words(_reply(AS_FOUND))

    assert words.startswith(AS_FOUND)                       # the trader's own words, whole and first
    meaning = words[len(AS_FOUND):]
    assert 'no share of the position was left for it' in meaning
    assert 'already been closed' in meaning and 'another order' in meaning
    assert 'was not sent' in meaning
    assert 'mmr positions' in meaning and 'mmr orders' in meaning
    assert 'only if the position is still held' in meaning


@pytest.mark.parametrize('error', [
    'DEFERRED: SELL 100 not placed: all 100 held are reserved by working reductions owned elsewhere [#41]',
    'UNKNOWN: broker inventory unreadable after cancellation',
    'UNKNOWN: competing reduction cancellation not confirmed',
    'Not connected',
    '',
])
def test_any_other_failure_is_printed_as_it_came(error):
    assert mmr_cli._close_failure_words(_reply(error)) == error


def test_a_close_with_nothing_to_close_keeps_its_own_sentence():
    reply = SimpleNamespace(error=AS_FOUND, nothing_to_close='WDS is no longer held: nothing was sent')
    assert mmr_cli._close_failure_words(reply) == 'WDS is no longer held: nothing was sent'


def test_the_sentence_the_command_line_recognises_is_the_one_the_trader_raises():
    """The explanation is hung on the trader's words. Were they reworded, it
    would silently stop being said: this fails instead."""
    raised = inspect.getsource(executioner).count(f"'UNKNOWN: {mmr_cli.NOTHING_LEFT_TO_REDUCE}")
    assert raised == 2, raised


# --------------------------------------------------------------------------- the command

def test_close_prints_the_meaning_and_still_fails():
    result = run_mmr(['close', 'WDS', '--yes'], sdk_over(AccountRpc(BOOK, place_order_simple=_nothing_left)))

    assert 'Close WDS: failed' in result.flat and 'reduction already filled or reserved' in result.flat
    assert 'no share of the position was left for it' in result.flat
    assert result.returncode == 1


def test_the_json_reply_carries_it_in_its_message_and_stays_a_failure():
    result = run_mmr(['--json', 'close', 'WDS', '--yes'],
                     sdk_over(AccountRpc(BOOK, place_order_simple=_nothing_left)))
    reply = json.loads(result.stdout[result.stdout.index('{'):])

    assert reply['success'] is False and result.returncode == 1
    assert AS_FOUND in reply['message']
    assert 'no share of the position was left for it' in reply['message']
