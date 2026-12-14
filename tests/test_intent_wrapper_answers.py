"""What the intent wrapper ANSWERS, read off what its journal holds.

Every order request (approve, ``buy`` / ``sell`` / ``close``, ``protect``,
resize) passes through ``Trader._run_order_intent``: it claims the request's
id in the order journal, runs the placement and files the outcome. This file is
about the answers that wrapper gives - not about which order goes out, which
is ``tests/test_intent_replay_rules.py`` and the fault table. Nothing here may
change what reaches the broker; ``tests/test_intent_wrapper_exits.py`` holds
that.

  * BUG-188: a request whose payload cannot be given a checksum is a worded
    refusal that says nothing was sent, not a raw TypeError.
"""
import pytest

from review.test_review_order_contract import _stock
from test_intent_replay_rules import _claim, _send, _sent, servers  # noqa: F401  (servers is a fixture)
from trader.messaging.trader_service_api import TraderServiceApi

# A mapping json cannot put in order: its keys are a number and a text. The
# request's checksum is taken over its arguments with their keys sorted.
UNSORTABLE = {1: 'a number for a key', 'order_type': 'MARKET'}


def _no_claim_and_nothing_at_the_broker(server, intent):
    journal = server.server_order_journal()
    assert journal.get(intent) is None, 'a request that could not be read was claimed'
    assert journal.list_reservations(None, include_settled=True) == []
    assert server.placed == []
    server.client.subscribe_place_order.assert_not_awaited()


# ---------------------------------------------------------------------------
# BUG-188: a payload that cannot be given a checksum
# ---------------------------------------------------------------------------

def _approve_path(server, intent):
    return server.place_expressive_order(_stock(), 'SELL', 40, UNSORTABLE, algo_name='orb_wds',
                                         client_intent_id=intent)


def _direct_path(server, intent):
    # The trader's own entry point of `mmr buy / sell / close`; the argument
    # that cannot be put in order is the limit price.
    return server._run_order_intent(
        'simple', intent, server._place_order_simple,
        (_stock(), 'SELL', None, 40, UNSORTABLE, True, 0.0),
        dict(algo_name='global', debug=False, skip_risk_gate=False, approver_key='',
             allow_open=True, allow_overnight=False))


def _protective_path(server, intent):
    return server.place_standalone_order(_stock(), 'SELL', 40, 'STP', aux_price=UNSORTABLE,
                                         order_ref='orb_wds', client_intent_id=intent)


def _resize_path(server, intent):
    return TraderServiceApi(server).trader.resize_position(_stock(), UNSORTABLE, client_intent_id=intent)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', [_approve_path, _direct_path, _protective_path, _resize_path],
                         ids=['approve', 'direct', 'protective', 'resize'])
async def test_a_request_that_cannot_be_given_a_checksum_is_refused_in_words(servers, path):
    """Until the repair each of these left the call as a TypeError ("'<' not
    supported between instances of 'str' and 'int'"), which `approve` reads as
    an outcome it does not know."""
    server = servers(held=100)

    result = await path(server, 'cannot-be-read')

    assert not result.is_success()
    assert str(result.error).startswith('malformed request: ')
    assert str(result.error).endswith('; nothing was sent')
    assert result.not_submitted is True
    assert result.client_intent_id == 'cannot-be-read'
    _no_claim_and_nothing_at_the_broker(server, 'cannot-be-read')


@pytest.mark.asyncio
async def test_the_refusal_of_an_unreadable_request_carries_none_of_the_words_a_reply_is_filed_by(servers):
    """Rule R9: `approve` and the executor file a reply by these words."""
    server = servers(held=100)

    result = await _approve_path(server, 'cannot-be-read')

    text = str(result.error).lower()
    for word in ('unknown', 'deferred:', 'partial:', 'timeout', 'timed out', 'connection', 'reject', 'refus',
                 'risk gate', 'margin', 'leverage'):
        assert word not in text, word


@pytest.mark.asyncio
async def test_the_same_id_is_free_for_the_request_once_it_can_be_read(servers):
    """Control: nothing was claimed, so the id is not spent, and a readable
    request under it is placed exactly as it always was."""
    server = servers(held=100)
    assert not (await _approve_path(server, 'one-request')).is_success()

    result = await _send(server, 'expressive', 'SELL', 40, 'one-request')

    assert result.is_success(), result.error
    assert _sent(server) == [('MKT', 'SELL', 40.0)] and _claim(server, 'one-request') == ('SUBMITTED', 1)
