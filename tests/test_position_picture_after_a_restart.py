"""What "a fill of an own order was seen NOW" means across a restart and a reconnect.

An order waits for the broker's position report after a fill of one of this service's own orders
(``tests/test_order_waits_for_the_position_picture.py``). "A fill was seen" is: the broker says
that MORE of an own order has traded than this process KNOWS of it. As first built, a process
knew nothing of an order until it had heard of it, and counted from zero - so after a restart
the first status the broker sent of an order that had partly filled BEFORE the restart (the
confirmation of its cancel carries what it had filled, as every status does) was taken for a
fill seen now. No position report follows such a status - nothing traded - and the next order
on the instrument waited its whole two seconds for one, on a picture that was true (found by
the execution model's last pass of 2026-12-16).

THE RULE. What this process knows of an own order starts

  * at NOTHING FILLED for an order this process sent (ib_async's ``newOrderEvent``);
  * at what the connection LISTS for an order it already lists when the set-up registers the
    handlers (``Trader._own_orders_listed``);
  * at the FIRST REPORT this process sees of any other own order - which is history.

Here on the real ``Trader.connect()`` and set-up, a real ``ib_async`` ``IB`` object and a
scripted gateway that speaks IBKR's protobuf frames (``tests/trader_connect_harness.py``):

  1. a restart with an order partly filled before it, then the confirmation of its cancel, or
     its next status: no order waits (FAILS on the unit as first built: the instrument read
     "behind");
  2. the execution replay the set-up makes is history: ib_async emits no execution event for a
     row of an answered request, and no order waits for it (held; it passed before too);
  3. a reconnect inside one process: the statuses the new connection replays, and a fill that
     happened while the socket was down, make no order wait - the new connection's own
     positions read reflects that fill and settles the instrument (held; it passed before too);
  4. a working GTC stop placed by an EARLIER process that fills AFTER the restart IS a fill
     seen now - by its status, and by its live execution (held: this is what the rule above
     must not lose; without the listing it reads as history);
  5. an order this process sent, whose first report already says it has filled, is a fill seen
     now (held: without the ``newOrderEvent`` note it reads as history);
  6. an order the connection lists WITHOUT a status figure - an open-order row whose status row
     has not come, a completed-order row - is known by the largest figure the connection holds
     of it: the executions ib_async's start-up attached to it, the order row's own filled
     quantity (FAILS on the revision as first built: it read "nothing filled", and what the
     order had filled before the start was a fill seen now at its next status).
"""
from __future__ import annotations

import pytest
from decimal import Decimal
from types import SimpleNamespace

from ib_async import Order, OrderStatus, Stock, Trade

from trader.trading.trading_runtime import Trader
from trader_connect_harness import PAPER_ACCOUNT, Stage, execution_frame, order_frames

AMD = 4391
# 140 were held; a resting limit exit of all 140; 40 of it traded before the process started.
PARTLY = dict(order_id=41, perm_id=880041, con_id=AMD, symbol='AMD', action='SELL', quantity='140',
              order_type='LMT', limit_price=171.25, tif='GTC', order_ref='manual', status='Submitted', filled='40')
RESTING = {**PARTLY, 'filled': '0'}
STOP = dict(order_id=43, perm_id=880043, con_id=AMD, symbol='AMD', action='SELL', quantity='100',
            order_type='STP', aux_price=149.38, tif='GTC', order_ref='orb_amd', status='PreSubmitted')
HELD_100 = ((PAPER_ACCOUNT, AMD, 'AMD', '100', 162.37),)
HELD_140 = ((PAPER_ACCOUNT, AMD, 'AMD', '140', 162.37),)
REQUEST_BOUND_S = 0.5


@pytest.fixture
def stage(tmp_path, monkeypatch):
    stage = Stage(tmp_path, monkeypatch)
    stage.shorten_request_bounds(REQUEST_BOUND_S)
    stage.shorten_runtime_sleeps()
    yield stage
    stage.close()


def _set_up(trader) -> bool:
    return (trader.scheduler is not None and getattr(trader, '_setup_complete_ib', None) is trader.client.ib
            and getattr(trader, '_positions_synced_ib', None) is trader.client.ib
            and not getattr(trader, '_reconnecting', False))


def _started(stage, positions, orders):
    stage.gateway.positions, stage.gateway.orders = positions, orders
    trader = stage.build()
    trader.connect()
    assert stage.settle(lambda: _set_up(trader) and trader.book.get_open_order_count() == len(orders))
    stage.settle(timeout=0.2)                    # the start-up reconciliation has run
    assert trader._position_picture_behind(AMD) is False
    return trader


# ---------------------------------------------------------------------------
# 1. A restart, then the end (or the next status) of an order that had partly filled before it
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('listed', ['by the connect', "by the set-up's own read"])
@pytest.mark.parametrize('status', ['Cancelled', 'PendingCancel', 'PreSubmitted'])
def test_after_a_restart_a_status_of_an_order_that_had_partly_filled_before_it_is_no_fill(stage, status, listed):
    """100 held and reported; the order the connection lists has 40 of 140 filled - before this
    process started. The broker says something of it (the confirmation of its cancel; a cancel
    that is pending; a status of the working order): every such message carries the 40. Nothing
    traded now, no position report will follow, and the next order on the instrument does not
    wait. (As first built: it waited the whole bound.)"""
    if listed == 'by the connect':
        _loads_its_orders_at_connect(stage, (PARTLY,))
    trader = _started(stage, HELD_100, (PARTLY,))

    stage.gateway.report(PARTLY, status=status, filled='40')

    assert trader._position_picture_behind(AMD) is False


@pytest.mark.parametrize('listed', ['by the connect', "by the set-up's own read"])
def test_after_a_restart_more_of_that_order_trading_is_a_fill_seen_now(stage, listed):
    """... and when MORE of it trades, that is a fill seen now: the 60 on top of the 40 the
    connection listed."""
    if listed == 'by the connect':
        _loads_its_orders_at_connect(stage, (PARTLY,))
    trader = _started(stage, HELD_100, (PARTLY,))

    stage.gateway.report(PARTLY, status='Submitted', filled='100')

    assert trader._position_picture_behind(AMD) is True


# ---------------------------------------------------------------------------
# 2. The execution replay of the set-up
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('listed', [True, False], ids=['the order is still working', 'the order has ended'])
def test_the_execution_replay_of_the_setup_makes_no_order_wait(stage, listed):
    """The set-up asks the broker for the day's executions (``Trader._replay_broker_executions``)
    and is answered with the 40 that traded before the restart. A row of an answered request is
    history: no fill is seen, and no order waits."""
    stage.gateway.executions = ((PARTLY, '0000e1a5.6941c2b1.01.01', '40', '40'),)
    trader = _started(stage, HELD_100, (PARTLY,) if listed else ())

    assert 'executions' in stage.gateway.requests
    assert trader._position_picture_behind(AMD) is False
    if listed:
        stage.gateway.report(PARTLY, status='Cancelled', filled='40')
        assert trader._position_picture_behind(AMD) is False


# ---------------------------------------------------------------------------
# 3. A reconnect inside one process
# ---------------------------------------------------------------------------

def _reconnected(stage, trader, positions, orders):
    first = trader.client.ib
    stage.gateway.positions, stage.gateway.orders = positions, orders
    first.client.conn.connection_lost(None)              # the peer closes the socket
    assert stage.settle(lambda: trader.client.ib is not first and _set_up(trader), timeout=10.0)
    stage.settle(timeout=0.2)
    assert stage.gateway.connections == 2


def test_a_reconnect_replays_what_was_seen_and_no_order_waits(stage):
    """The order rests with nothing filled; the socket drops and comes back; the new connection
    lists the order as it was. Its replayed status, and the confirmation of its cancel after
    it, report nothing this process had not seen."""
    trader = _started(stage, HELD_140, (RESTING, STOP))

    _reconnected(stage, trader, HELD_140, (RESTING, STOP))
    assert trader._position_picture_behind(AMD) is False
    stage.gateway.report(RESTING, status='Cancelled', filled='0')

    assert trader._position_picture_behind(AMD) is False


def test_a_fill_that_happened_while_the_socket_was_down_makes_no_order_wait(stage):
    """40 of the resting order trade while the socket is down. The new connection lists the
    order with 40 filled and reads the account's positions - 100 - in its set-up: that read
    reflects the fill, so there is no report to wait for. The fill is history for this
    connection, and so is every later status that repeats it."""
    trader = _started(stage, HELD_140, (RESTING,))

    _reconnected(stage, trader, HELD_100, (PARTLY,))
    assert trader._position_picture_behind(AMD) is False
    stage.gateway.report(PARTLY, status='Cancelled', filled='40')

    assert trader._position_picture_behind(AMD) is False


# ---------------------------------------------------------------------------
# 4. A working stop of an EARLIER process fills after the restart: a fill seen now
# ---------------------------------------------------------------------------

def _loads_its_orders_at_connect(stage, orders) -> None:
    """ib_async's own connect asks for the open orders before it returns, so the connection
    LISTS them when the set-up registers its handlers - and the trader's own read of the same
    orders, a moment later, changes nothing and emits no event. (The stage replaces that
    connect; this delivers its answer where it would arrive.)"""
    accept = stage.gateway.accept

    def accept_and_list(ib, client_id):
        accept(ib, client_id)
        for order in orders:
            for frame in order_frames(order, account=PAPER_ACCOUNT, client_id=client_id,
                                      filled=order.get('filled', '0')):
                ib.client._onSocketHasData(frame)

    stage.gateway.accept = accept_and_list


@pytest.mark.parametrize('listed', ['by the connect', "by the set-up's own read"])
@pytest.mark.parametrize('first_word', ['its status', 'its execution'])
def test_a_stop_of_an_earlier_process_that_fills_after_the_restart_is_a_fill_seen_now(stage, first_word, listed):
    """The protective stop of a holding was placed by the process before this one and is
    working, nothing filled, when this process connects. It fills. That IS a fill seen now -
    whether the broker's first word of it is the order's status or its execution, and whether
    the connection listed the order before the set-up registered its handlers (then the fill
    is the first word those handlers hear of it: what the connection lists is what is known)
    or the set-up's own read did - and the order that follows waits for the position report."""
    if listed == 'by the connect':
        _loads_its_orders_at_connect(stage, (STOP,))
    trader = _started(stage, HELD_100, (STOP,))

    if first_word == 'its status':
        stage.gateway.report(STOP, status='Filled', filled='100')
    else:
        stage.gateway.report_execution(STOP, '0000e1a5.6941c2b1.01.02', '100', '100')

    assert trader._position_picture_behind(AMD) is True


# ---------------------------------------------------------------------------
# 5. An order this process sent, whose first report already says it has filled
# ---------------------------------------------------------------------------

def test_an_order_this_process_sent_starts_at_nothing_filled(stage):
    """ib_async tells of a new order when ``placeOrder`` hands it over (``newOrderEvent``), and
    the broker's first word of a market order can already be its fill. That fill is seen now:
    this process sent the order, so nothing of it had filled before."""
    trader = _started(stage, HELD_100, ())
    ib = trader.client.ib
    sent = dict(order_id=57, perm_id=880057, con_id=AMD, symbol='AMD', action='SELL', quantity='30',
                order_type='MKT', tif='DAY', order_ref='manual', status='Filled')
    trade = Trade(Stock(conId=AMD, symbol='AMD', exchange='SMART', currency='USD'),
                  Order(orderId=57, clientId=stage.gateway.client_id, account=PAPER_ACCOUNT, action='SELL',
                        totalQuantity=30, orderType='MKT', tif='DAY', orderRef='manual'),
                  OrderStatus(orderId=57, status='PendingSubmit'))
    ib.wrapper.trades[(stage.gateway.client_id, 57)] = trade
    ib.newOrderEvent.emit(trade)                         # what IB.placeOrder does for a new order
    assert trader._position_picture_behind(AMD) is False

    stage.gateway.report(sent, status='Filled', filled='30')

    assert trader._position_picture_behind(AMD) is True


def test_the_first_report_of_an_own_order_nobody_listed_is_history(stage):
    """An own order this process did not send and the connection did not list when the set-up
    registered the handlers: what its first report says has filled is what this process knows
    of it from then on, not a fill seen now. What trades after that report is."""
    trader = _started(stage, HELD_100, ())
    late = {**PARTLY, 'order_id': 61, 'perm_id': 880061}

    stage.gateway.report(late, status='Submitted', filled='40')
    assert trader._position_picture_behind(AMD) is False

    stage.gateway.report(late, status='Submitted', filled='55')
    assert trader._position_picture_behind(AMD) is True


# ---------------------------------------------------------------------------
# 6. An order the connection lists without a status figure
# ---------------------------------------------------------------------------

def _lists_by_its_order_row_alone(stage, order, *, executed=None) -> None:
    """The connection lists an own order by its open-order row ALONE when the set-up registers
    its handlers - the status row has not come (IBKR does not promise one) - and, where
    ``executed``, holds the execution of it that ib_async's own start-up loaded and attached
    to the order. (The stage replaces ib_async's connect; this delivers what it would hold.)"""
    accept = stage.gateway.accept

    def accept_and_list(ib, client_id):
        accept(ib, client_id)
        ib.client._onSocketHasData(order_frames(order, account=PAPER_ACCOUNT, client_id=client_id,
                                                filled=order.get('filled', '0'))[0])
        if executed:
            ib.client._onSocketHasData(execution_frame(
                order, account=PAPER_ACCOUNT, client_id=client_id, request_id=-1,
                exec_id='0000e1a5.6941c2b1.01.21', shares=executed, cumulative=executed))

    stage.gateway.accept = accept_and_list


def _started_listing_by_hand(stage, positions, orders=()):
    stage.gateway.positions, stage.gateway.orders = positions, orders
    trader = stage.build()
    trader.connect()
    assert stage.settle(lambda: _set_up(trader))
    stage.settle(timeout=0.2)
    return trader


@pytest.mark.parametrize('then', ['the confirmation of its cancel', "the set-up's own read lists it with its status"])
def test_an_order_listed_without_its_status_is_known_by_the_executions_the_connection_holds(stage, then):
    """100 held and reported. The connection lists the order by its open-order row alone - no
    status figure - and holds the execution of the 40 that traded before this process started.
    Read by its status alone the order had "nothing filled", and its next status - the
    confirmation of its cancel, or merely the status row the set-up's own open-orders read
    brings, AFTER the positions read - counted those 40 as a fill seen now: the next order on
    the instrument waited two seconds with nothing having traded. What is known of a listed
    order is the largest figure the connection holds of it."""
    _lists_by_its_order_row_alone(stage, PARTLY, executed='40')
    listed_again = then != 'the confirmation of its cancel'
    trader = _started_listing_by_hand(stage, HELD_100, (PARTLY,) if listed_again else ())

    assert trader._own_orders_known().get(41) == 40.0
    if not listed_again:
        stage.gateway.report(PARTLY, status='Cancelled', filled='40')

    assert trader._position_picture_behind(AMD) is False


def test_a_stop_listed_without_its_status_that_fills_is_still_a_fill_seen_now(stage):
    """... and a working stop of an earlier process, listed by its order row alone with nothing
    executed, is known with nothing filled: when it fills, that IS a fill seen now."""
    _lists_by_its_order_row_alone(stage, STOP)
    trader = _started_listing_by_hand(stage, HELD_100)
    assert trader._own_orders_known().get(43) == 0.0 and trader._position_picture_behind(AMD) is False

    stage.gateway.report(STOP, status='Filled', filled='100')

    assert trader._position_picture_behind(AMD) is True


def _listed(status_filled=None, executions=(), filled_quantity=None):
    return SimpleNamespace(
        order=SimpleNamespace(filledQuantity=filled_quantity),
        orderStatus=SimpleNamespace(filled=status_filled),
        fills=[SimpleNamespace(execution=SimpleNamespace(cumQty=cumulative)) for cumulative in executions])


@pytest.mark.parametrize('trade, known', [
    (_listed(), 0.0),                                                    # nothing stated: nothing filled
    (_listed(Decimal('40')), 40.0),                                      # its status
    (_listed(None, [Decimal('25'), Decimal('40')]), 40.0),               # no status figure: its executions
    (_listed(Decimal('40'), [Decimal('40'), Decimal('60')]), 60.0),      # an execution the status is behind
    (_listed(None, (), Decimal('40')), 40.0),                            # a completed-order row: the order's own
    (_listed(Decimal('100'), [Decimal('40')], Decimal('100')), 100.0),
    (_listed(None, [None, float('nan')], 1.7976931348623157e308), 0.0),  # figures that say nothing
    (_listed(float('nan'), [Decimal('40')]), None),                      # a status that cannot be read: left
    (_listed(Decimal('-1')), None),                                      # ... to the order's first report
])
def test_what_a_listed_order_has_filled_is_the_largest_figure_the_connection_holds_of_it(trade, known):
    assert Trader._filled_as_listed(trade) == known

