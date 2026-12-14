"""An exit held behind an unconfirmed send, and the release its reason names (BUG-139).

Forty shares are held and all forty are spoken for by a stop whose send
never came back (``uncertain_stop``: the reservation stands, the broker shows
nothing). Every exit of the position is then DEFERRED, and the reason ends in
the way out: `mmr reservations` to look, `mmr reservations settle ...` to
release. That second command was given without `--attest`, which its handler
demands - run as written it released nothing.

The repair is one string. This file sends six exits into that state through
the real Trader and RPC handler (the review harness's coordinated trader, with
its durable journal) and states two things separately:

* what happens to the exit - DEFERRED, nothing at the broker, nothing
  cancelled. This half holds on the tree before the repair exactly as after
  it (checked on a scratch worktree of the base when the repair was made): a
  sentence cannot refuse, delay or resize the exit it is appended to;
* what the operator is told - the command, with its attestation.
"""
import pytest

from review.test_review_order_contract import _coordinated_trader, _stock
from test_server_reduction_reservations import uncertain_stop
from trader.messaging.trader_service_api import TraderServiceApi

RELEASE = 'mmr reservations settle <intent_id> <client_id> <order_id> --reason "..." --attest'


@pytest.fixture
def server(tmp_path):
    trader = _coordinated_trader(tmp_path, held=40)
    trader._ib_upstream_connected = True
    trader._ib_upstream_error = ''
    trader.data = None
    yield trader
    trader.order_tracker.close(timeout=1)
    if getattr(trader, '_server_order_journal', None) is not None:
        trader._server_order_journal.journal.close()


def _direct(trader, quantity, limit=None):
    return TraderServiceApi(trader).place_order_simple(
        _stock(), 'SELL', None, quantity, limit, market_order=limit is None)


#: name -> the exit, as its caller sends it
EXITS = {
    'a close at the market (mmr close)': lambda t: _direct(t, 40),
    'a partial close at a limit (mmr sell --quantity --limit)': lambda t: _direct(t, 15, 9.5),
    'an approved closing proposal': lambda t: t.place_expressive_order(
        _stock(), 'SELL', 40, {'order_type': 'LIMIT', 'limit_price': 9.5}, client_intent_id='approved-close'),
    "a strategy's close": lambda t: t.place_expressive_order(
        _stock(), 'SELL', 40, {'order_type': 'MARKET'}, algo_name='orb_audit', client_intent_id='strategy-close'),
    'a protective stop (mmr protect)': lambda t: t.place_standalone_order(
        _stock(), 'SELL', 40, 'STP', aux_price=8.5, client_intent_id='second-stop'),
    'a sale through zero (its reducing 40 of 60)': lambda t: _direct(t, 60),
}


async def _deferred(server, name):
    await uncertain_stop(server)
    cancels = server.client.ib.cancelOrder.call_count
    reply = await EXITS[name](server)
    return reply, server.client.ib.cancelOrder.call_count - cancels


@pytest.mark.asyncio
@pytest.mark.parametrize('name', sorted(EXITS))
async def test_an_exit_behind_an_unconfirmed_send_is_deferred_and_nothing_reaches_the_broker(server, name):
    """As before the repair: the wording changes nothing about the order."""
    reply, cancels = await _deferred(server, name)

    assert not reply.is_success() and 'DEFERRED:' in str(reply.error), reply.error
    assert 'unconfirmed earlier sends' in str(reply.error)
    assert server.placed == [], f'{name}: {[(t.order.action, t.order.totalQuantity) for t in server.placed]}'
    assert cancels == 0
    # the unconfirmed send still holds its shares: the exit did not release or replace it
    held, = [row for row in server.server_order_journal().reservations(server.ib_account)
             if row['intent_id'] == 'uncertain-stop']
    assert held['quantity'] == 40


@pytest.mark.asyncio
@pytest.mark.parametrize('name', sorted(EXITS))
async def test_the_reason_of_a_deferred_exit_gives_the_release_with_its_attestation(server, name):
    reply, _cancels = await _deferred(server, name)

    assert f'release it with `{RELEASE}`' in str(reply.error), reply.error
    # ... and still by the prefix every caller classifies the reply by
    assert 'DEFERRED:' in str(reply.error)
