"""What `mmr cancel N` answers.

A cancel is a request: IB applies it, or not, some time after it is written.
Three things were wrong with what the operator - and the strategy executor,
which cancels its own stops through the same call - was told about one:

* a cancel the trader did not make was "Cancel failed: None": the reason was
  an ERROR in trader_service's log and nowhere else (BUG-234);
* a cancel asked while trader_service had no IB socket failed with ib_async's
  own two words, "Not connected", which name neither the order nor whether
  anything was written (BUG-431, the words only);
* the command printed "Cancelled order N" for every reply that was not a
  failure - also for an order that had FILLED before the cancel was typed
  (BUG-235);
* and the trader's ERROR for a cancel it declines was written once per
  request, which for a strategy close waiting on its stop is once a second
  (BUG-271, the trader's half).

Everything here runs the production command line, the production SDK, the
production ``TraderServiceApi`` / ``Trader`` / ``TradeExecutioner`` over a real
``BookSubject``, and a real ``ib_async.IB`` whose socket is the only thing
replaced: "the order reads PendingCancel" means what it means in production,
because ib_async's own ``cancelOrder`` wrote it. Every reply crosses the wire
encoding before the SDK reads it.

What reaches the BROKER beside all this - nothing new, and no exit differently
- is tests/test_cancel_answers_exit_differential.py.
"""
import json
import logging
from decimal import Decimal
from types import SimpleNamespace

import pytest
from ib_async import IB, Future, Order, OrderStatus, Position, Stock, Trade

from command_harness import _the_cli, no_role_and_no_key, sdk_over
from trader.messaging.clientserver import pack, unpack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.book import BookSubject
from trader.trading.executioner import TradeExecutioner
from trader.trading.trading_runtime import Trader

ACCOUNT, OWN, OTHER = 'DU_CANCEL_ANSWERS', 7, 9
AMD = Stock('AMD', 'SMART', 'USD', conId=4391)

# The words a caller files a reply by (rule R9 of the fix plan). A reason added to a reply that had
# none must not make any reader file the cancel as something else.
FILING_WORDS = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection', 'reject',
                'refus', 'risk gate', 'margin', 'leverage')


@pytest.fixture(autouse=True)
def _an_operators_shell():
    with no_role_and_no_key():
        yield


class Desk:
    """trader_service as the SDK reaches it for a cancel, and the broker session behind it."""

    def __init__(self, *, connected=True):
        self.ib = IB()
        self.written: list = []                 # order ids for which a cancel request left the client
        if connected:
            self.ib.client.cancelOrder = lambda order_id, *a, **k: self.written.append(order_id)   # no socket
        else:
            # The real client, never connected: only its outbound queue is watched.
            self.ib.client.sendMsg = lambda *a, **k: self.written.append('a frame')
        trader = object.__new__(Trader)
        trader.trading_runtime_ib_client_id = OWN
        trader.ib_account = ACCOUNT
        trader.book = BookSubject()
        trader.client = SimpleNamespace(ib=self.ib)
        trader.executioner = TradeExecutioner()
        trader.executioner.connect(trader)
        self.trader = trader
        self.api = TraderServiceApi(trader)
        self.mmr, self.rpc = sdk_over(self)

    # -- the broker ------------------------------------------------------------
    def rest(self, order_id, *, client_id=OWN, total=50, tracked=True) -> Trade:
        """A working SELL ``total`` at a limit appears in the book (and, ``tracked``, in the session)."""
        order = Order(orderId=order_id, clientId=client_id, permId=0, action='SELL', totalQuantity=total,
                      orderType='LMT', lmtPrice=100, account=ACCOUNT)
        trade = Trade(AMD, order, OrderStatus(orderId=order_id, status='Submitted'))
        if tracked:
            self.ib.wrapper.trades[self.ib.wrapper.orderKey(client_id, order_id, 0)] = trade
            self.report(trade, 'Submitted', 0)
        self.trader.book.add_update_trade(trade)
        return trade

    def report(self, trade, status, filled, quantities=True):
        """IB sends an order status; ``quantities=False``: with no figures in it."""
        total = int(trade.order.totalQuantity)
        self.ib.wrapper.orderStatus(
            trade.order.orderId, status, Decimal(filled) if quantities else None,
            Decimal(total - filled) if quantities else None, Decimal(100), 0, 0, Decimal(100),
            trade.order.clientId, '')

    # -- the endpoints the SDK calls ---------------------------------------------
    def get_status(self):
        return {'ib_upstream_connected': True}

    def cancel_order(self, order_id):
        return unpack(pack(self.api.cancel_order(order_id)))


def _cancel(desk, order_id, capsys, monkeypatch, *, as_json=True):
    """`mmr [--json] cancel N` through the production parser and dispatcher.
    Returns ``(what was printed, the exit status the process would end with)``."""
    cli = _the_cli()
    monkeypatch.setattr(cli, '_json_mode', cli._json_mode)
    monkeypatch.setattr(cli, '_exit_code', 0)
    logging.disable(logging.CRITICAL)           # as main() does for every command without --debug
    try:
        capsys.readouterr()
        cli.dispatch(desk.mmr, cli.build_parser().parse_args(
            (['--json'] if as_json else []) + ['cancel', str(order_id)]))
    finally:
        logging.disable(logging.NOTSET)
    out = capsys.readouterr().out
    return (json.loads(out) if as_json else ' '.join(out.split())), cli._exit_code


# ---------------------------------------------------------------------------
# BUG-234: a cancel the trader does not make says why
# ---------------------------------------------------------------------------

def _no_such_order(desk):
    return 999, ('order 999 was NOT cancelled', 'no order 999 is known to this trader session', 'nothing was sent')


def _another_clients(desk):
    desk.rest(13, client_id=OTHER)
    return 13, ('order 13 was NOT cancelled', 'placed by API client 9', 'not by MMR', 'nothing was sent',
                'cannot be reached behind it')


def _placed_by_hand(desk):
    desk.rest(0, client_id=0)
    return 0, ('order 0 was NOT cancelled', 'placed by hand in TWS', 'not by MMR', 'nothing was sent')


def _not_tracked(desk):
    desk.rest(11, tracked=False)
    return 11, ('the cancel for order 11 was written', 'does not track the order', '`mmr orders`')


NOT_MADE = [_no_such_order, _another_clients, _placed_by_hand, _not_tracked]


@pytest.mark.parametrize('case', NOT_MADE, ids=lambda case: case.__name__.strip('_'))
@pytest.mark.parametrize('as_json', [True, False], ids=['json', 'text'])
def test_a_cancel_that_was_not_made_tells_the_operator_why(case, as_json, capsys, monkeypatch):
    desk = Desk()
    order_id, words = case(desk)

    printed, status = _cancel(desk, order_id, capsys, monkeypatch, as_json=as_json)

    message = printed['message'] if as_json else printed
    assert message.startswith('Cancel failed: ') and 'None' not in message, message
    assert all(word in message for word in words), message
    assert status == 1 and (not as_json or printed['success'] is False)
    assert desk.written == ([11] if case is _not_tracked else []), 'what is written to IB changed'


@pytest.mark.parametrize('case', NOT_MADE, ids=lambda case: case.__name__.strip('_'))
def test_the_reason_carries_no_word_a_caller_files_a_reply_by(case):
    desk = Desk()
    order_id, _ = case(desk)

    reply = desk.cancel_order(order_id)

    assert not reply.is_success() and isinstance(reply.error, str) and reply.error
    assert [word for word in FILING_WORDS if word in reply.error] == [], reply.error
    assert reply.obj is None and reply.not_submitted is False     # the reply's other fields are as they were


def test_only_a_request_that_was_written_is_said_to_have_been_written():
    """The one reason that says a cancel request left for IB is the one case
    in which it did; the others say that nothing was sent, and nothing was."""
    for case in NOT_MADE:
        desk = Desk()
        order_id, _ = case(desk)
        reply = desk.cancel_order(order_id)
        assert ('was written' in reply.error) == bool(desk.written), (case.__name__, reply.error)
        assert ('nothing was sent' in reply.error) == (not desk.written), (case.__name__, reply.error)


def test_a_cancel_that_is_made_carries_no_reason_and_writes_the_request_once():
    """The control: an own working order. The reply is the success it was, with the Trade."""
    desk = Desk()
    desk.rest(11)

    reply = desk.cancel_order(11)

    assert reply.is_success() and reply.error is None
    assert reply.obj.order.orderId == 11 and reply.obj.orderStatus.status == 'PendingCancel'
    assert desk.written == [11]


def test_to_market_repeats_the_reason_of_the_cancel_it_could_not_make():
    """`mmr to-market N` cancels first; "cancel not confirmed (None)" was all it said."""
    desk = Desk()
    trade = desk.rest(11, tracked=False)
    desk.get_trades = lambda: {11: [trade]}
    desk.get_positions = lambda: [Position(ACCOUNT, AMD, 50, 100.0)]     # long 50: the SELL reduces

    result = desk.mmr.to_market(11)

    assert not result.is_success()
    assert 'cancel not confirmed (the cancel for order 11 was written' in result.error, result.error


# ---------------------------------------------------------------------------
# BUG-431 (the words): a cancel asked while trader_service has no IB socket
# ---------------------------------------------------------------------------

def test_a_cancel_with_no_ib_socket_writes_nothing_and_its_error_names_the_order():
    """The real ib_async client, never connected. It raises ``ConnectionError``
    before it queues a frame; that is still what leaves the handler - the
    same type, so whoever catches it does what it did - and it now says which
    order was not cancelled and that nothing was sent (it said "Not
    connected")."""
    desk = Desk(connected=False)
    trade = desk.rest(11)

    with pytest.raises(ConnectionError) as raised:
        desk.api.cancel_order(11)

    assert type(raised.value) is ConnectionError
    assert str(raised.value) == ('order 11 was NOT cancelled: trader_service is not connected to IB; '
                                 'nothing was sent')
    assert desk.written == [], 'a frame was queued on a socket that is not connected'
    assert trade.orderStatus.status == 'Submitted', 'the order was marked as being cancelled'
    assert str(raised.value.__cause__) == 'Not connected'       # ib_async's own error is kept beside it


@pytest.mark.parametrize('raised_by_the_send', [
    ConnectionResetError('Connection reset by peer'),           # a subclass: raised by a write, not before it
    BrokenPipeError('Broken pipe'),
    RuntimeError('event loop is closed'),
], ids=lambda error: type(error).__name__)
def test_any_other_failure_of_the_send_leaves_as_it_was_raised(raised_by_the_send):
    """Only the refusal ib_async makes BEFORE it queues the frame proves that
    nothing was sent. Anything else says nothing about the wire and is not
    reworded."""
    desk = Desk()
    desk.rest(11)

    def send(order_id, *a, **k):
        raise raised_by_the_send

    desk.ib.client.cancelOrder = send

    with pytest.raises(type(raised_by_the_send)) as raised:
        desk.api.cancel_order(11)

    assert raised.value is raised_by_the_send


def test_a_connection_error_while_the_client_says_it_is_connected_is_not_reworded():
    """The same plain type, raised while the client reports a connection: no
    proof that nothing left, so no sentence that says so."""
    desk = Desk()
    desk.rest(11)
    error = ConnectionError('Not connected')

    def send(order_id, *a, **k):
        raise error

    desk.ib.client.cancelOrder = send
    desk.ib.client.isConnected = lambda: True

    with pytest.raises(ConnectionError) as raised:
        desk.api.cancel_order(11)

    assert raised.value is error


# ---------------------------------------------------------------------------
# BUG-235: the command reads what happened to the order
# ---------------------------------------------------------------------------
#
# As found (065f8e7e), for every one of the six cases below: "Cancelled order
# 11", success true, exit status 0 - and one cancel request written to IB,
# which is as it stays.

def _filled(desk):
    desk.report(desk.rest(11), 'Filled', 50)
    return dict(success=False, status='Filled', filled=50.0,
                words=('Order 11 had already FILLED 50', 'nothing was cancelled', '`mmr portfolio`'))


def _part_filled_then_cancelled(desk):
    desk.report(desk.rest(11), 'Cancelled', 20)
    return dict(success=False, status='Cancelled', filled=20.0,
                words=('Order 11 had already FILLED 20 of 50 before it ended (Cancelled)', 'nothing was cancelled',
                       '`mmr portfolio`'))


def _cancelled(desk):
    desk.report(desk.rest(11), 'Cancelled', 0)
    return dict(success=True, status='Cancelled', filled=0.0,
                words=('Order 11 had already ended (Cancelled) with nothing filled', 'nothing was cancelled'))


def _inactive(desk):
    desk.report(desk.rest(11), 'Inactive', 0)               # ended by the venue, nothing filled
    return dict(success=True, status='Inactive', filled=0.0,
                words=('Order 11 had already ended (Inactive) with nothing filled', 'nothing was cancelled'))


def _working(desk):
    desk.rest(11)
    return dict(success=True, status='PendingCancel', filled=0.0,
                words=('Cancel requested for order 11', '`mmr orders` shows when the broker confirms'))


def _working_and_part_filled(desk):
    desk.report(desk.rest(11), 'Submitted', 20)
    return dict(success=True, status='PendingCancel', filled=20.0,
                words=('Cancel requested for order 11', '20 of 50 had already filled',
                       '`mmr orders` shows when the broker confirms'))


WHAT_HAPPENED = [_filled, _part_filled_then_cancelled, _cancelled, _inactive, _working, _working_and_part_filled]


@pytest.mark.parametrize('case', WHAT_HAPPENED, ids=lambda case: case.__name__.strip('_'))
def test_cancel_says_what_happened_to_the_order(case, capsys, monkeypatch):
    desk = Desk()
    expected = case(desk)

    printed, exit_status = _cancel(desk, 11, capsys, monkeypatch)

    assert all(word in printed['message'] for word in expected['words']), printed['message']
    assert printed == {'success': expected['success'], 'message': printed['message'], 'order_id': 11,
                       'status': expected['status'], 'filled': expected['filled']}
    assert exit_status == (0 if expected['success'] else 1)
    assert 'Cancelled order' not in printed['message']          # the bare word is never the answer
    assert desk.written == [11], 'the cancel request is still written, once, whatever the order was'
    assert [(call.method, call.arguments) for call in desk.rpc.changes()] == [('cancel_order', {'order_id': 11})]


@pytest.mark.parametrize('case', WHAT_HAPPENED, ids=lambda case: case.__name__.strip('_'))
def test_the_same_answer_in_words_for_a_person(case, capsys, monkeypatch):
    desk = Desk()
    expected = case(desk)

    printed, exit_status = _cancel(desk, 11, capsys, monkeypatch, as_json=False)

    assert all(word in printed for word in expected['words']), printed
    assert exit_status == (0 if expected['success'] else 1)


def test_an_order_that_filled_with_no_figures_reported_is_still_a_failure_for_its_size(capsys, monkeypatch):
    """IB can send the Filled status without quantities. The order filled all
    the same: the answer is the failure, for the order's size."""
    desk = Desk()
    desk.report(desk.rest(11), 'Filled', 0, quantities=False)

    printed, exit_status = _cancel(desk, 11, capsys, monkeypatch)

    assert (printed['success'], exit_status, printed['status'], printed['filled']) == (False, 1, 'Filled', 50.0)
    assert 'Order 11 had already FILLED 50' in printed['message']


@pytest.mark.parametrize('figure', ['NaN', 'Infinity', '-1'])
def test_an_ended_order_whose_fills_cannot_be_read_is_not_said_to_have_filled_nothing(figure, capsys, monkeypatch):
    desk = Desk()
    trade = desk.rest(11)
    desk.report(trade, 'Cancelled', 0)
    trade.orderStatus.filled = Decimal(figure)

    printed, exit_status = _cancel(desk, 11, capsys, monkeypatch)

    assert (printed['success'], exit_status, printed['filled']) == (False, 1, None)
    assert 'what it filled could not be read' in printed['message'] and '`mmr portfolio`' in printed['message']
    assert 'nothing filled' not in printed['message']


def test_a_reply_with_no_order_in_it_is_a_request_and_nothing_more(capsys, monkeypatch):
    """A service that answers success without the Trade (no production service
    does; the SDK's fakes do): the command claims no more than that it asked."""
    from trader.common.reactivex import SuccessFail
    desk = Desk()
    desk.cancel_order = lambda order_id: SuccessFail.success()

    printed, exit_status = _cancel(desk, 42, capsys, monkeypatch)

    assert printed == {'success': True, 'order_id': 42, 'status': None, 'filled': None,
                       'message': 'Cancel requested for order 42; `mmr orders` shows when the broker confirms'}
    assert exit_status == 0


def test_control_the_servers_answer_for_a_finished_order_stays_a_success():
    """What the command reads is the Trade; the endpoint's own answer is not
    changed (`mmr to-market` requires it - tests/test_to_market_machine.py)."""
    for status, filled in (('Filled', 50), ('Cancelled', 20), ('Cancelled', 0), ('Inactive', 0)):
        desk = Desk()
        desk.report(desk.rest(11), status, filled)
        reply = desk.cancel_order(11)
        assert reply.is_success() and reply.error is None, (status, reply.error)
        assert desk.written == [11]


# ---------------------------------------------------------------------------
# BUG-271 (the trader's half): the ERROR for one cancel asked again and again
# ---------------------------------------------------------------------------
#
# As found (065f8e7e): one ERROR per request. The strategy executor asks for
# the cancel of a holding's stop on every management pass, once a second.

class _Clock:
    def __init__(self, desk):
        self.now = 5000.0
        desk.trader.executioner._cancel_log_clock = lambda: self.now

    def pass_(self, seconds):
        self.now += seconds


def _errors(caplog):
    return [record.getMessage() for record in caplog.records
            if record.levelno >= logging.ERROR and 'client_id is different' in record.getMessage()]


def test_the_same_cancel_asked_once_a_second_is_one_error_and_every_request_is_answered(caplog):
    desk = Desk()
    desk.rest(13, client_id=OTHER)
    clock = _Clock(desk)

    with caplog.at_level(logging.DEBUG):
        replies = []
        for _ in range(120):                    # two minutes of a close waiting on this cancel
            replies.append(desk.cancel_order(13))
            clock.pass_(1.0)

    assert len(_errors(caplog)) == 1, _errors(caplog)
    # the requests themselves: each looked up, decided and answered, with the reason
    assert all(not reply.is_success() and 'placed by API client 9' in reply.error for reply in replies)
    assert desk.written == []
    # and none of them is lost from the record: the other 119 are there at DEBUG
    quiet = [record for record in caplog.records
             if record.levelno == logging.DEBUG and 'client_id is different' in record.getMessage()]
    assert len(quiet) == 119


def test_it_is_said_again_at_intervals_while_it_lasts_with_how_often_it_was_asked(caplog):
    desk = Desk()
    clock = _Clock(desk)
    every = desk.trader.executioner.CANCEL_NOT_MADE_SAID_EVERY_S
    assert 60.0 <= every <= 1800.0              # minutes, not seconds and not hours

    with caplog.at_level(logging.ERROR):
        for _ in range(int(2 * every) + 1):     # a request a second for two intervals and one second
            desk.cancel_order(999)
            clock.pass_(1.0)

    errors = _errors(caplog)
    assert len(errors) == 3, errors
    assert 'more time(s)' not in errors[0]
    assert f'asked {int(every) - 1} more time(s) since this was last said' in errors[1], errors[1]
    assert f'asked {int(every) - 1} more time(s) since this was last said' in errors[2], errors[2]


def test_another_order_or_another_reason_is_said_at_once(caplog):
    """The line is rationed per cancel, not for the trader: a second order
    number, and the same number once its reason changes, are each an ERROR
    of their own in the same second."""
    desk = Desk()
    _Clock(desk)

    with caplog.at_level(logging.ERROR):
        desk.cancel_order(999)                              # no such order
        desk.cancel_order(999)
        desk.cancel_order(998)                              # another number
        desk.rest(999, client_id=OTHER)                     # now another client's order is under 999
        desk.cancel_order(999)
        desk.cancel_order(999)

    errors = _errors(caplog)
    assert len(errors) == 3, errors
    assert 'None' in errors[0] and 'None' in errors[1] and 'clientId=9' in errors[2]


def test_a_cancel_that_was_made_in_between_starts_the_count_again(caplog):
    desk = Desk()
    _Clock(desk)
    theirs = desk.rest(13, client_id=OTHER)

    with caplog.at_level(logging.ERROR):
        desk.cancel_order(13)                               # said
        desk.rest(13)                                       # our own order 13 is now the book's newest
        assert desk.cancel_order(13).is_success()
        desk.trader.book.add_update_trade(theirs)           # and theirs hides it again
        desk.cancel_order(13)                               # said: this is a new spell

    assert len(_errors(caplog)) == 2
    assert desk.written == [13]


def test_a_clock_that_runs_backwards_never_silences_the_line(caplog):
    desk = Desk()
    clock = _Clock(desk)

    with caplog.at_level(logging.ERROR):
        desk.cancel_order(999)
        clock.pass_(-3600.0)
        desk.cancel_order(999)

    assert len(_errors(caplog)) == 2


# ---------------------------------------------------------------------------
# What IB ends with it (2026-12-29)
# ---------------------------------------------------------------------------

GOLD = Future('1OZ', '20270127', 'COMEX', conId=765079312, currency='USD', multiplier='1')


def _pair(desk, *, group='517776981', contract=AMD, action='SELL', stop=None, client_id=OWN):
    """The legs of a bracket that was placed on this connection: the group is in IB's own copy of the orders alone."""
    legs = desk.rest(11, total=8), desk.rest(12, total=8, client_id=client_id)
    for leg in legs:
        leg.contract, leg.order.action, leg.order.parentId = contract, action, 10
        leg.serverOrder = Order(ocaGroup=group, ocaType=3)
    legs[1].order.orderType, legs[1].order.lmtPrice, legs[1].order.auxPrice = 'STP', 0, 735.2
    for name, value in (stop or {}).items():
        setattr(legs[1].order, name, value)
    return legs


@pytest.mark.parametrize('how, says', [
    ({}, 'IB ends order 12 with it (STP SELL 8 AMD stop 735.2): the two are one group. What is held has no stop then: `mmr protect AMD --stop 735.2` places one'),
    ({'action': 'BUY', 'contract': GOLD}, 'What is held has no stop then: `mmr protect --conid 765079312 --stop 735.2 --action BUY` places one'),
    ({'stop': {'orderType': 'TRAIL', 'trailingPercent': 2.5, 'auxPrice': None}}, '`mmr protect AMD --trail 2.5` places one')], ids=['a share', 'a short future', 'a trailing stop'])
def test_the_cancel_of_a_target_names_the_stop_that_goes_with_it(how, says, capsys, monkeypatch):
    """Measured on paper with 2 F: the stop of a bracket was gone in the second its target was cancelled, and the answer
    was "Cancel requested" and nothing else."""
    desk = Desk()
    _pair(desk, **how)
    printed, exit_status = _cancel(desk, 11, capsys, monkeypatch)
    assert printed['success'] is True and exit_status == 0 and printed['message'].startswith('Cancel requested for order 11')
    line, = printed['ends_with_it']
    assert line.endswith(says), line
    assert desk.written == [11], 'the cancel is the one that was asked for, and no other'

    desk = Desk()
    _pair(desk, **how)
    text, _status = _cancel(desk, 11, capsys, monkeypatch, as_json=False)
    assert ' '.join(says.split()) in text


def test_the_cancel_of_the_stop_names_the_target_and_places_nothing_instead(capsys, monkeypatch):
    desk = Desk()
    _pair(desk)
    printed, _status = _cancel(desk, 12, capsys, monkeypatch)
    assert printed['ends_with_it'] == ['IB ends order 11 with it (LMT SELL 8 AMD limit 100): the two are one group'] and desk.written == [12]


@pytest.mark.parametrize('case', ['no group', 'another group', 'of another client', 'ended before', 'it had filled'])
def test_nothing_is_named_that_does_not_go_with_it(case, capsys, monkeypatch):
    desk = Desk()
    target, stop = _pair(desk, group='' if case == 'no group' else '517776981', client_id=OTHER if case == 'of another client' else OWN)
    if case == 'another group':
        stop.serverOrder.ocaGroup = '517776982'
    if case == 'ended before':
        desk.report(stop, 'Cancelled', 0)
    if case == 'it had filled':
        desk.report(target, 'Filled', 8)
    printed, _status = _cancel(desk, 11, capsys, monkeypatch)
    assert 'ends_with_it' not in printed


def test_a_group_that_cannot_be_read_costs_the_words_and_not_the_cancel(capsys, monkeypatch):
    desk = Desk()
    _pair(desk)
    desk.trader._exit_report_fields = lambda trade: (_ for _ in ()).throw(LookupError('broken'))
    printed, exit_status = _cancel(desk, 11, capsys, monkeypatch)
    assert printed['success'] is True and exit_status == 0 and 'ends_with_it' not in printed and desk.written == [11]
