"""``cancel-all`` cancels this client's working orders and names the rest
(owner decision 12 of 2026-12-13).

Until 2026-12 ``Trader.cancel_all`` walked every order NUMBER the book had
ever held (BUG-50): a cancel was written for orders that had filled or been
cancelled, and one order of another client - the book is filled from an
all-clients read, so a single manual TWS order is enough - made the whole
call answer failure although every order it may cancel had been cancelled.

What is held here:

4. ``cancel-all`` asks for one cancel for every order THIS client placed
   whose latest status is not an ended one (a status that is not known
   included), none for any other order - an order with no API order number
   never, whatever client id it carries - answers success with their numbers
   and names, in ``warnings``, every other order the book shows working (not
   one that has ended at the broker, ``Trader.ended_elsewhere``); a cancel
   that could not be made still fails the call, naming the order;
5. the command line prints both lists (``--json``: ``cancelled``,
   ``not_cancelled``) and no longer says "All orders cancelled".

Everything runs the real ``BookSubject``, ``Trader.cancel_all``,
``TradeExecutioner.cancel_order_id``, the real ``TraderServiceApi`` reply
through the wire's encoding and the production SDK, parser and dispatcher;
only ``ib.cancelOrder`` is a recorder.
"""
import json
import logging
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import Order, OrderStatus

from command_harness import _the_cli, no_role_and_no_key, sdk_over
from test_book_by_identity import (
    ACCOUNT, OTHER, OWN, TWS, _event, _identity, _records, _runtime, _the_latest_all_clients_answer_lists, _trade,
    ext_unpack_roundtrip,
)
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.executioner import order_left_working_line

ENDED = OrderStatus.DoneStates
WORKING = sorted(OrderStatus.ActiveStates | OrderStatus.UncertainStates)


def _numbers(orders):
    return [(order.clientId, order.orderId) for order in orders]


@settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(events=st.lists(_event.filter(lambda event: not event[4]), max_size=12))
def test_cancel_all_cancels_this_clients_orders_that_have_not_ended_once_and_names_the_rest(events):
    """Over any sequence of order events - numbers that collide across
    clients and manual orders included: a cancel is asked for exactly the
    orders this client placed whose LATEST status is not an ended one, each
    once; every other order whose latest status is not an ended one is named
    in the reply's warnings, once; nothing else is."""
    trades = _records(events)
    trader, _ = _runtime(*trades)
    asked = []
    trader.cancel_order = lambda order_id: asked.append(order_id) or SimpleNamespace(order_id=order_id)
    latest = {}
    for trade in trades:
        latest[_identity(trade)] = trade
    not_ended = {identity: trade for identity, trade in latest.items() if trade.orderStatus.status not in ENDED}

    result = trader.cancel_all()

    own = [identity[1] for identity in not_ended if identity[0] == OWN]
    assert asked == own and result.is_success() and result.obj == own
    assert result.warnings == [order_left_working_line(trade.order)
                               for identity, trade in not_ended.items() if identity[0] != OWN]
    assert len(set(result.warnings)) == len(result.warnings)


@pytest.mark.parametrize('status', [None] + WORKING)
def test_cancel_all_cancels_an_own_order_whose_status_is_not_an_ended_one_unknown_included(status):
    working, unknown = _trade(1), _trade(2, status=status)
    trader, session = _runtime(working, unknown)

    result = TraderServiceApi(trader).cancel_all()

    assert _numbers(session.sent) == [(OWN, 1), (OWN, 2)]
    assert result.is_success() and result.obj == [1, 2] and result.warnings == []


def test_cancel_all_cancels_an_own_order_that_was_only_ever_seen_as_a_bare_order():
    bare = Order(orderId=5, clientId=OWN, action='BUY', totalQuantity=1, account=ACCOUNT)
    trader, session = _runtime(bare)
    assert TraderServiceApi(trader).cancel_all().obj == [5] and session.sent == [bare]


def test_cancel_all_names_every_working_order_it_may_not_cancel_and_cancels_none_of_them():
    mine = _trade(1)
    trader, session = _runtime(mine, _trade(9001, 77), _trade(0, TWS, perm_id=424242), _trade(14, TWS),
                               _trade(3, OTHER, 'Filled'), _trade(0, TWS, 'Cancelled', perm_id=5))

    result = ext_unpack_roundtrip(TraderServiceApi(trader).cancel_all())      # as the RPC caller receives it

    assert _numbers(session.sent) == [(OWN, 1)]
    assert result.is_success() and result.obj == [1]
    assert result.warnings == ['order 9001 placed by API client 77', 'manual order permId 424242',
                               'order 14 placed by API client 0']


def test_cancel_all_does_not_name_an_order_that_has_ended_elsewhere():
    mine, theirs, gone = _trade(1), _trade(41, OTHER), _trade(0, TWS, perm_id=11)
    trader, session = _runtime(mine, theirs, gone)
    _the_latest_all_clients_answer_lists(trader, theirs, seen=[theirs, gone])

    result = trader.cancel_all()

    assert _numbers(session.sent) == [(OWN, 1)] and result.obj == [1]
    assert result.warnings == ['order 41 placed by API client 9']


@pytest.mark.parametrize('own', [TWS, OWN])
def test_cancel_all_never_asks_for_the_cancel_of_an_order_that_has_no_api_order_number(own):
    """IB applies a cancel written on our connection to OUR order of that
    number. An order with no API order number has none to write - also when
    it carries this trader's own client id (a trader that connects as client
    0 shares that id with every order placed by hand in TWS)."""
    manual, numberless = _trade(0, TWS, perm_id=11), _trade(0, own, perm_id=12)
    trader, session = _runtime(manual, numberless, own=own)
    asked = []
    trader.cancel_order = lambda order_id: asked.append(order_id)

    result = trader.cancel_all()

    assert asked == [] and session.sent == []
    assert result.is_success() and result.obj == []
    assert result.warnings == ['manual order permId 11', 'manual order permId 12']


def test_a_cancel_that_could_not_be_made_still_fails_the_call_naming_it():
    trader, session = _runtime(_trade(1), _trade(2), _trade(41, OTHER))
    session.unknown = {2}

    result = TraderServiceApi(trader).cancel_all()

    assert _numbers(session.sent) == [(OWN, 1), (OWN, 2)]
    assert not result.is_success() and result.error == 'Failed to cancel: [2]'


# ---------------------------------------------------------------------------
# 5. The command line
# ---------------------------------------------------------------------------

@pytest.fixture
def an_operators_shell():
    with no_role_and_no_key():
        yield


class _Service:
    """trader_service as the SDK reaches it for a cancel-all: the real handler
    over the real Trader, its reply through the wire's encoding."""

    def __init__(self, trader):
        self.api = TraderServiceApi(trader)

    def get_status(self):
        return {'ib_upstream_connected': True}

    def cancel_all(self):
        return ext_unpack_roundtrip(self.api.cancel_all())


def _cancel_all_printed(trader, capsys, monkeypatch, *, as_json):
    """`mmr [--json] cancel-all` through the production parser, dispatcher and
    SDK. Returns ``(what was printed, the exit status the process would end with)``."""
    cli = _the_cli()
    monkeypatch.setattr(cli, '_json_mode', cli._json_mode)
    monkeypatch.setattr(cli, '_exit_code', 0)
    mmr, _ = sdk_over(_Service(trader))
    logging.disable(logging.CRITICAL)           # as main() does for every command without --debug
    try:
        capsys.readouterr()
        cli.dispatch(mmr, cli.build_parser().parse_args((['--json'] if as_json else []) + ['cancel-all']))
    finally:
        logging.disable(logging.NOTSET)
    out = capsys.readouterr().out
    return (json.loads(out) if as_json else ' '.join(out.split())), cli._exit_code


def test_the_command_prints_what_was_cancelled_and_what_is_left_working(capsys, monkeypatch, an_operators_shell):
    trader, session = _runtime(_trade(1), _trade(2), _trade(9001, 77), _trade(0, TWS, perm_id=424242))

    printed, status = _cancel_all_printed(trader, capsys, monkeypatch, as_json=False)

    assert _numbers(session.sent) == [(OWN, 1), (OWN, 2)] and status == 0
    assert 'Cancel requested for 2 working order(s) placed by MMR: #1, #2' in printed
    assert 'Left working, NOT placed by MMR' in printed
    assert 'order 9001 placed by API client 77' in printed and 'manual order permId 424242' in printed
    assert 'All orders cancelled' not in printed


def test_the_json_answer_carries_the_two_lists(capsys, monkeypatch, an_operators_shell):
    trader, _ = _runtime(_trade(1), _trade(9001, 77))
    printed, status = _cancel_all_printed(trader, capsys, monkeypatch, as_json=True)
    assert status == 0 and printed['success'] is True
    assert printed['cancelled'] == [1] and printed['not_cancelled'] == ['order 9001 placed by API client 77']

    nothing, _ = _cancel_all_printed(_runtime()[0], capsys, monkeypatch, as_json=True)
    assert nothing['cancelled'] == [] and nothing['not_cancelled'] == []
    assert 'nothing was cancelled' in nothing['message'] and 'All orders cancelled' not in nothing['message']


def test_a_failed_cancel_all_is_still_printed_as_a_failure_in_the_services_words(
        capsys, monkeypatch, an_operators_shell):
    trader, session = _runtime(_trade(1), _trade(2))
    session.unknown = {2}

    printed, status = _cancel_all_printed(trader, capsys, monkeypatch, as_json=True)

    assert status == 1 and printed == {'success': False, 'message': 'Cancel-all failed: Failed to cancel: [2]'}
