"""`mmr to-market N` asks whose order it read before it cancels anything (BUG-231).

The trader's book keeps every order it has seen under its BARE number, newest
first, and `to-market N` takes the instrument, the side and the size from the
newest entry. Another API client's order can carry the number of one of ours.
Today that ends at the server's cancel, which declines an order this client
did not place. With the cancel alone repaired (the owner's decision 12: a
cancel that finds OUR order behind another client's), the measured result was
the wrong order: `to-market 12` cancelled MMR's BUY 30 of one instrument and
sent a market SELL 30 of the OTHER client's instrument.

The guard: when the entries under the number were placed by more than one API
client, the SDK asks the trader which client it is (``execution_snapshot``
reports ``client_id``), and an order that client did not place is not
converted - no cancel is asked for, nothing is placed, and the answer names
whose order it is.

It must not cost an exit. So the question is asked only for a shared number
(a conversion of any other order makes the same requests as before - held by
tests/test_to_market_ended_orders.py, cell for cell, against the function as
it was), and a trader that does not say which client it is leaves the order
to the server's cancel, as before.

The harness is the floor of tests/test_to_market_machine.py: the production
SDK over the production ``TraderServiceApi``, a real book, a real executioner
and a real ``ib_async.IB`` without a socket. Its own API client is 7; the
other client here is 9, as in tests/test_cancel_scope.py.
"""
import logging

import pytest
from ib_async import Order, OrderStatus, Trade

from command_harness import no_role_and_no_key, run_cli
from test_to_market_machine import ACCOUNT, AMD, CLIENT_ID, SHOP, Floor, _sent

OTHER = 9


@pytest.fixture(autouse=True)
def _quiet_and_unrestricted():
    logging.disable(logging.CRITICAL)
    try:
        with no_role_and_no_key():
            yield
    finally:
        logging.disable(logging.NOTSET)


class _Floor(Floor):
    """The floor, with a trader that reports which API client it is - what the
    production ``Trader.execution_snapshot`` puts under ``client_id``."""

    def __init__(self, *args, reports_its_client=True, **kwargs):
        super().__init__(*args, **kwargs)
        self.reports_its_client = reports_its_client

    def execution_snapshot(self, intent_id='', order_ids=None):
        if not self.reports_its_client:
            raise TimeoutError('execution_snapshot timed out')
        return {'client_id': self.api.trader.trading_runtime_ib_client_id, 'orders': [], 'positions': []}

    def another_clients(self, order_id, side, total, contract):
        """Client 9's working order of the same NUMBER reaches the book, as an
        all-clients open-order read delivers it."""
        order = Order(orderId=order_id, clientId=OTHER, permId=9000 + order_id, action=side, totalQuantity=total,
                      orderType='LMT', lmtPrice=20, account=ACCOUNT)
        trade = Trade(contract, order, OrderStatus(orderId=order_id, clientId=OTHER, status='Submitted',
                                                   remaining=total))
        self.book.add_update_trade(trade)
        return trade

    def our_order_is_heard_of_again(self, order):
        """An event for OUR order reaches the book after the other client's:
        ours is the newest entry under the number again."""
        self.book.add_update_trade(self.ib.wrapper.trades[self.ib.wrapper.orderKey(CLIENT_ID, order.order_id, 0)])


def _ours_then_theirs(**kwargs):
    """Our BUY 30 AMD is #12; newer under the same number, client 9's SELL 30 SHOP."""
    floor = _Floor({AMD.conId: 0, SHOP.conId: 200}, **kwargs)
    floor.rest('SELL', 200, contract=SHOP, order_type='STP')               # 11: a bystander
    ours = floor.rest('BUY', 30)
    assert ours.order_id == 12
    theirs = floor.another_clients(12, 'SELL', 30, SHOP)
    assert floor.book.get_trade(12) is theirs
    return floor, ours, theirs


def _the_repaired_cancel(floor, ours):
    """A stub of the cancel as decision 12 repairs it: `cancel 12` finds OUR
    order behind the other client's, writes the request, and the broker
    confirms - our order's event is the newest in the book."""
    def cancel_order(order_id):
        from trader.common.reactivex import SuccessFail
        trade = floor.ib.wrapper.trades[floor.ib.wrapper.orderKey(CLIENT_ID, order_id, 0)]
        floor.ib.cancelOrder(trade.order)
        floor.end(ours, 'Cancelled')
        floor.our_order_is_heard_of_again(ours)
        return SuccessFail.success(obj=trade)
    floor.cancel_order = cancel_order


class TestAnotherClientsOrderIsNotConverted:

    def test_no_cancel_is_asked_for_and_nothing_is_placed_and_the_answer_names_the_client(self):
        floor, ours, _theirs = _ours_then_theirs()

        result = floor.to_market(ours)

        assert not result.is_success()
        assert floor.rpc.sent('cancel_order') == [], 'the server was asked to cancel an order that was not read as ours'
        assert floor.rpc.changes() == [] and floor.cancel_requests == [] and floor.replacements == []
        assert result.not_submitted, 'nothing was sent, and the answer must say so by its mark'
        assert f'API client {OTHER}' in result.error and f'API client {CLIENT_ID}' in result.error
        assert 'SELL 30 SHOP' in result.error, 'the answer names the order that was read'
        assert 'Nothing was cancelled or placed' in result.error
        assert ours.status == 'Submitted'

    def test_with_the_cancel_repaired_our_order_is_not_cancelled_and_their_instrument_is_not_sold(self):
        """The measured case. Without the guard: cancels=[12] and a market
        SELL 30 of SHOP - the other client's instrument and side."""
        floor, ours, _theirs = _ours_then_theirs()
        _the_repaired_cancel(floor, ours)

        result = floor.to_market(ours)

        assert not result.is_success() and result.not_submitted
        assert floor.cancel_requests == [], 'our own order was cancelled for a conversion of somebody else\'s'
        assert _sent(floor) == [], f'placed {_sent(floor)}'
        assert ours.status == 'Submitted'

    def test_the_words_are_none_a_caller_sorts_replies_by(self):
        floor, ours, _theirs = _ours_then_theirs()
        said = floor.to_market(ours).error.lower()
        for word in ('unknown', 'deferred', 'partial', 'timeout', 'timed out', 'connection', 'reject', 'refus',
                     'risk gate', 'margin', 'leverage'):
            assert word not in said, word

    def test_the_operator_reads_it_on_the_command_line(self, capsys):
        import json
        floor, ours, _theirs = _ours_then_theirs()

        run_cli(floor.mmr, ['to-market', ours.order_id])

        said = json.loads(capsys.readouterr().out)
        assert said['success'] is False
        assert said['message'].startswith('to-market failed: Order #12 was NOT converted')
        assert f'API client {OTHER}' in said['message']
        assert floor.rpc.changes() == []


class TestAnOrderOfOursIsConvertedAsItWas:
    """The guard takes no conversion away: not ours behind theirs when ours is
    the entry that was read, not one whose owner the trader does not report,
    and not one whose number nobody shares."""

    def test_our_order_is_converted_when_it_is_the_newest_under_a_shared_number(self):
        """A SELL 50 of a long 50 - an exit - whose number an older order of
        client 9 carries too."""
        floor = _Floor({AMD.conId: 50, SHOP.conId: 200})
        floor.rest('SELL', 200, contract=SHOP, order_type='STP')
        floor.another_clients(12, 'BUY', 30, SHOP)
        ours = floor.rest('SELL', 50)
        assert ours.order_id == 12 and floor.book.get_trade(12).order.clientId == CLIENT_ID

        result = floor.to_market(ours, script=[('end', 'Cancelled', 'reported')])

        assert result.is_success(), result.error
        assert floor.cancel_requests == [12]
        assert _sent(floor) == [('SELL', 50, 'MARKET', AMD.conId)]

    def test_a_trader_that_does_not_say_which_client_it_is_leaves_an_exit_as_it_was(self):
        """The same exit beside a trader whose snapshot cannot be read: it goes
        out. Whose order was read is then the server's cancel's to decide, as
        it was before the guard."""
        floor = _Floor({AMD.conId: 50, SHOP.conId: 200}, reports_its_client=False)
        floor.rest('SELL', 200, contract=SHOP, order_type='STP')
        floor.another_clients(12, 'BUY', 30, SHOP)
        ours = floor.rest('SELL', 50)

        result = floor.to_market(ours, script=[('end', 'Cancelled', 'reported')])

        assert result.is_success(), result.error
        assert floor.cancel_requests == [12]
        assert _sent(floor) == [('SELL', 50, 'MARKET', AMD.conId)]

    def test_and_their_order_read_beside_such_a_trader_ends_at_the_servers_cancel_as_before(self):
        floor, ours, _theirs = _ours_then_theirs(reports_its_client=False)

        result = floor.to_market(ours)

        assert not result.is_success() and 'cancel not confirmed' in result.error
        assert f'API client {OTHER}' in result.error               # the server's cancel says whose it is
        assert floor.cancel_requests == [] and floor.replacements == []

    def test_a_number_nobody_shares_costs_no_request(self):
        """The trader is asked which client it is for a shared number only."""
        floor = _Floor({AMD.conId: 50, SHOP.conId: 200})
        ours = floor.rest('SELL', 50)

        assert floor.to_market(ours, script=[('end', 'Cancelled', 'reported')]).is_success()

        assert floor.rpc.sent('execution_snapshot') == []
        assert _sent(floor) == [('SELL', 50, 'MARKET', AMD.conId)]

    def test_a_lone_order_of_another_client_ends_at_the_servers_cancel_which_names_it(self):
        """Not shared, so not asked about: the server declines the cancel and
        says whose order it is (tests/test_cancel_scope.py)."""
        floor = _Floor({AMD.conId: 50, SHOP.conId: 200})
        order = floor.rest('SELL', 50)
        floor.trade(order.order_id).order.clientId = OTHER

        result = floor.to_market(order)

        assert not result.is_success() and 'cancel not confirmed' in result.error
        assert f'API client {OTHER}' in result.error
        assert floor.rpc.sent('execution_snapshot') == []
        assert floor.cancel_requests == [] and floor.replacements == []
