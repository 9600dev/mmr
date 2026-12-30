"""IB errorEvent messages: one MMR log line each, at a level that fits the code.

Regression for the 2026-11-05 smoke test:
* every IB error appeared four times — ib_async's raw "Error <code>, reqId"
  line plus MMR's "ibrx reqId" line, which logging.yaml then wrote TWICE into
  errors_<ts>.log (logger-level AND root-level error_file_handler; covered in
  test_log_retention_and_routing.py). Reconnects additionally restored the
  name-mangled ``__handle_error`` as an UNBOUND function, which raised (and was
  logged by eventkit) on every subsequent IB error.
* benign codes (farm status, 2109, 10349, scanner-cancel 162/365) at ERROR.
"""
import asyncio
import logging

import pytest
from ib_async import IB

from trader.listeners import ib_informational
from trader.listeners.ib_informational import ib_log_level
from trader.listeners.ibreactive import (
    EventLayoutError, IBAIORx, _event_slots, _restore_event_handlers,
    _snapshot_event_handlers,
)


# --------------------------------------------------------------------------
# The policy table
# --------------------------------------------------------------------------

@pytest.mark.parametrize('code', [2104, 2106, 2107, 2158, 202])
def test_debug_codes(code):
    assert ib_log_level(code, 'x') == logging.DEBUG


@pytest.mark.parametrize('code', [2103, 2105, 2108, 2119, 2157, 2109, 10349])
def test_info_codes(code):
    assert ib_log_level(code, 'x') == logging.INFO


@pytest.mark.parametrize('code', [10089, 310])
def test_actionable_warning_codes(code):
    assert ib_log_level(code, 'requires additional subscription') == logging.WARNING


def test_scanner_cancel_ack_is_info_but_other_162_stays_error():
    assert ib_log_level(162, 'Historical Market Data Service error message:'
                             'API scanner subscription cancelled: 1054') == logging.INFO
    assert ib_log_level(162, 'Historical Market Data Service error message:Error: '
                             'Market Scanner is not configured for one of the chosen '
                             'locations.') == logging.ERROR
    assert ib_log_level(162, 'HMDS query returned no data') == logging.ERROR
    assert ib_log_level(162, '') == logging.ERROR


def test_365_after_cancel_is_info():
    assert ib_log_level(365, 'No scanner subscription found for ticker id:1053') == logging.INFO
    assert ib_log_level(365, 'something else') == logging.ERROR


def test_cancelling_an_order_that_is_already_cancelled_is_info():
    """2026-11-16: closing a bracket cancels the take-profit; IB cancels the
    stop with it (one OCA group); MMR's own cancel for the stop then gets
    10148. That was an ERROR line for the order being exactly as asked."""
    already = 'OrderId 2476 that needs to be cancelled cannot be cancelled, state: Cancelled.'
    assert ib_log_level(10148, already) == logging.INFO


def test_cancelling_an_order_whose_cancel_is_already_on_its_way_is_info():
    """2026-12-29: the same second cancel, told a moment earlier. IB was still
    ending the stop that goes with a cancelled target, and answered ours with
    "state: PendingCancel"; 202 followed 0.2 s later."""
    under_way = 'OrderId 2476 that needs to be cancelled cannot be cancelled, state: PendingCancel.'
    assert ib_log_level(10148, under_way) == logging.INFO
    for still_working in ('Submitted', 'PreSubmitted', 'PendingSubmit', 'Inactive'):
        assert ib_log_level(10148, under_way.replace('PendingCancel', still_working)) == logging.ERROR


def test_a_cancel_that_lost_the_race_with_a_fill_is_still_an_error():
    assert ib_log_level(10148, 'OrderId 2476 that needs to be cancelled cannot be cancelled, state: Filled.') == logging.ERROR
    assert ib_log_level(10148, 'OrderId 2476 that needs to be cancelled is not found.') == logging.ERROR
    assert ib_log_level(10148, '') == logging.ERROR


def test_an_order_held_until_the_venue_opens_is_a_warning_not_an_error():
    """Found 2026-11-14: a bracket placed on a Saturday wrote an ERROR line (and
    an errors_<ts>.log entry) for IB's notice that the order waits for the open.
    The order was accepted. Other 399 texts are not known to be benign."""
    held = ('Order Message:\nBUY 1 AIG NYSE\nWarning: Your order will not be placed at the '
            'exchange until 2026-11-16 04:00:00 US/Eastern')
    assert ib_log_level(399, held) == logging.WARNING
    assert ib_log_level(399, 'Order Message: something IB has never been seen to say') == logging.ERROR
    assert ib_log_level(399, '') == logging.ERROR
    assert ib_log_level(201, held) == logging.ERROR            # the text alone never downgrades a rejection


def test_rest_of_ib_warning_range_is_warning():
    assert ib_log_level(2150, 'Invalid position trade derived value') == logging.WARNING
    assert ib_log_level(2110, 'Connectivity between TWS and server is broken') == logging.WARNING


def test_the_warning_range_is_2100_to_2199_and_its_neighbours_are_errors():
    # The ends of the range, and the first code on either side of it (a code no table names).
    assert ib_log_level(2100, 'x') == logging.WARNING and ib_log_level(2199, 'x') == logging.WARNING
    assert ib_log_level(2099, 'x') == logging.ERROR and ib_log_level(2200, 'x') == logging.ERROR


# IBKR's own text for the five order messages the owner decided are notices
# about an order IB accepted (decision 48, 2026-12-13).
NOTICES_ABOUT_A_LIVE_ORDER = {
    404: 'Shares for this order are not immediately available for short sale. The order will be held while '
         'we attempt to locate the shares.',
    481: 'Order size was reduced.',
    10233: 'Defaults were inherited from CASH preset during the creation of this order.',
    131: 'The sweep-to-fill flag and display size are only valid for US stocks routed through SMART, and '
         'will be ignored.',
    10018: 'Orders use EV warning.',
}


@pytest.mark.parametrize('code', sorted(NOTICES_ABOUT_A_LIVE_ORDER))
def test_a_notice_about_an_order_ib_accepted_is_a_warning_not_an_error(code):
    """Until decision 48 each of these was an ERROR line (and an
    errors_<ts>.log entry the health monitor escalates) for an order IB had
    taken: held while shares are located, reduced in size, given a preset
    default, an attribute ignored, a pricing warning. WARNING, not INFO: a
    held or a reduced protective order has to be seen."""
    assert ib_log_level(code, NOTICES_ABOUT_A_LIVE_ORDER[code]) == logging.WARNING
    assert ib_log_level(code, 'x') == logging.WARNING           # whatever the text
    assert ib_log_level(code, '') == logging.WARNING
    assert ib_log_level(code) == logging.WARNING


@pytest.mark.parametrize('code', [105, 329, 434, 492, 110, 130, 132, 403, 405, 480, 482, 10017, 10019, 10232, 10234])
def test_the_warning_codes_the_decision_did_not_name_and_the_neighbours_of_the_five_stay_error(code):
    # 105, 329, 434, 492 "keep today's verdict"; 110 (and 321, below) stay rejections.
    for text in ('anything', '', *NOTICES_ABOUT_A_LIVE_ORDER.values()):
        assert ib_log_level(code, text) == logging.ERROR


@pytest.mark.parametrize('code', [200, 201, 354, 1100, 10197, 504, 321])
def test_real_failures_stay_error(code):
    assert ib_log_level(code, 'anything') == logging.ERROR


def test_10349_policy_shares_the_informational_order_table():
    assert ib_informational.INFORMATIONAL_ORDER_CODES <= ib_informational.INFO_CODES


# --------------------------------------------------------------------------
# IBAIORx handler: one line, mapped level, forwarding unchanged
# --------------------------------------------------------------------------

@pytest.fixture
def rx():
    return IBAIORx('127.0.0.1', 1, 1)


def _handle(rx, code, msg, req_id=7):
    seen = []
    sub = rx.error_subject.subscribe(on_next=seen.append)
    asyncio.run(rx._IBAIORx__handle_error(req_id, code, msg, None))
    sub.dispose()
    return seen


def _ibrx_records(caplog):
    return [r for r in caplog.records if r.name == 'ibreactivex' and 'errorCode' in r.getMessage()]


@pytest.mark.parametrize('code,msg,level', [
    (10089, 'Requested market data requires additional subscription for API.', logging.WARNING),
    (2109, "Order Event Warning:Attribute 'Outside Regular Trading Hours' is ignored", logging.INFO),
    (10349, 'Order TIF was set to DAY based on order preset.', logging.INFO),
    (162, 'Historical Market Data Service error message:API scanner subscription cancelled: 9', logging.INFO),
    (2103, 'Market data farm connection is broken:usfarm', logging.INFO),
    (200, 'No security definition has been found for the request', logging.ERROR),
    # decision 48: the five notices about an order IB accepted - one WARNING line each, still forwarded
    (404, NOTICES_ABOUT_A_LIVE_ORDER[404], logging.WARNING),
    (481, NOTICES_ABOUT_A_LIVE_ORDER[481], logging.WARNING),
    (10233, NOTICES_ABOUT_A_LIVE_ORDER[10233], logging.WARNING),
    (131, NOTICES_ABOUT_A_LIVE_ORDER[131], logging.WARNING),
    (10018, NOTICES_ABOUT_A_LIVE_ORDER[10018], logging.WARNING),
    # ... and the ones it left as they are
    (434, 'The order size cannot be zero.', logging.ERROR),
    (110, 'The price does not conform to the minimum price variation for this contract.', logging.ERROR),
    (321, "Error validating request.-'bN' : cause - Missing order exchange", logging.ERROR),
])
def test_handler_logs_once_at_mapped_level_and_forwards(rx, caplog, code, msg, level):
    caplog.set_level(logging.DEBUG, logger='ibreactivex')
    seen = _handle(rx, code, msg)
    records = _ibrx_records(caplog)
    assert len(records) == 1, [r.getMessage() for r in records]
    assert records[0].levelno == level
    assert len(seen) == 1 and seen[0].errorCode == code


def test_farm_ok_codes_logged_at_debug_and_not_forwarded(rx, caplog):
    caplog.set_level(logging.DEBUG, logger='ibreactivex')
    seen = _handle(rx, 2104, 'Market data farm connection is OK:usfarm', req_id=-1)
    records = _ibrx_records(caplog)
    assert [r.levelno for r in records] == [logging.DEBUG]
    assert 'farm status' in records[0].getMessage()
    assert seen == []


def test_farm_status_keeps_monitor_phrase(rx, caplog):
    caplog.set_level(logging.DEBUG, logger='ibreactivex')
    _handle(rx, 2119, 'Market data farm is connecting:usfarm', req_id=-1)
    (record,) = _ibrx_records(caplog)
    assert record.getMessage().startswith('ibrx farm status:')  # scripts/monitor_health.sh


# --------------------------------------------------------------------------
# Reconnect: the private handler must come back BOUND, exactly once
# --------------------------------------------------------------------------

def _errorevent_handler_slots(ib):
    # (obj, weakref, func) triples via the layout-agnostic reader: aeventkit and
    # the legacy eventkit store listeners differently (see _event_slots).
    return [slot for slot in _event_slots(ib.errorEvent) if slot[2].__name__ == '__handle_error']


def test_snapshot_restore_rebinds_name_mangled_handler(rx):
    handler = rx._IBAIORx__handle_error
    rx.ib.errorEvent += handler
    for _ in range(3):  # three reconnects
        snapshot = _snapshot_event_handlers(rx.ib)
        rx.ib = IB()
        _restore_event_handlers(rx.ib, snapshot)
        assert rx._IBAIORx__handle_error in rx.ib.errorEvent
        if rx._IBAIORx__handle_error not in rx.ib.errorEvent:  # what connect() does
            rx.ib.errorEvent += rx._IBAIORx__handle_error
        slots = _errorevent_handler_slots(rx.ib)
        assert len(slots) == 1
        _obj, weak, _func = slots[0]
        assert weak is not None and weak() is rx  # bound, not unbound


def test_error_after_reconnect_is_handled_once_without_eventkit_exception(rx, caplog):
    rx.ib.errorEvent += rx._IBAIORx__handle_error
    snapshot = _snapshot_event_handlers(rx.ib)
    rx.ib = IB()
    _restore_event_handlers(rx.ib, snapshot)
    if rx._IBAIORx__handle_error not in rx.ib.errorEvent:
        rx.ib.errorEvent += rx._IBAIORx__handle_error

    seen = []
    rx.error_subject.subscribe(on_next=seen.append)

    async def scenario():
        rx.ib.errorEvent.emit(5, 200, 'No security definition has been found', None)
        await asyncio.sleep(0.01)

    caplog.set_level(logging.DEBUG)
    asyncio.run(scenario())
    assert len(seen) == 1
    assert len(_ibrx_records(caplog)) == 1
    assert not [r for r in caplog.records if r.name == 'eventkit.event']


# --------------------------------------------------------------------------
# ib_async's raw line is muted only on MMR-handled instances
# --------------------------------------------------------------------------

class _ListHandler(logging.Handler):
    def __init__(self):
        super().__init__(logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append(record)


@pytest.fixture
def wrapper_log():
    """ib_async.wrapper does not propagate (logging.yaml), so caplog can't see
    it — attach a handler directly."""
    lg = logging.getLogger('ib_async.wrapper')
    handler = _ListHandler()
    old_level = lg.level
    lg.addHandler(handler)
    lg.setLevel(logging.DEBUG)
    yield handler
    lg.removeHandler(handler)
    lg.setLevel(old_level)


def _wrapper_records(handler):
    return handler.records


def test_raw_wrapper_error_line_muted_on_mmr_instance(rx, wrapper_log):
    rx.ib.wrapper.error(7, 200, 'No security definition has been found', '')
    assert not [r for r in _wrapper_records(wrapper_log) if 'reqId 7' in r.getMessage()]


def test_raw_wrapper_error_line_kept_on_plain_instance(wrapper_log):
    ib = IB()
    ib.wrapper.error(7, 200, 'No security definition has been found', '')
    assert [r for r in _wrapper_records(wrapper_log) if r.getMessage().startswith('Error 200, reqId 7')]


def test_quiet_logger_passes_other_wrapper_records(wrapper_log):
    ib = IB()
    ib_informational.quiet_handled_errors(ib)
    ib_informational.quiet_handled_errors(ib)  # idempotent
    ib.wrapper._logger.error('Error handling something unrelated')
    ib.wrapper._logger.warning('IBKR API validation warning: Trade(...)')
    ib.wrapper._logger.error('Error 200, reqId 3: dropped')
    messages = [r.getMessage() for r in _wrapper_records(wrapper_log)]
    assert messages == ['Error handling something unrelated', 'IBKR API validation warning: Trade(...)']


def test_quiet_logger_still_delegates_attributes():
    ib = IB()
    ib_informational.quiet_handled_errors(ib)
    assert ib.wrapper._logger.name == 'ib_async.wrapper'
    assert isinstance(ib.wrapper._logger.isEnabledFor(logging.ERROR), bool)


def test_informational_install_still_works_with_quiet_logger(rx):
    """10349 keeps a live order live (ib_informational.install) on an IBAIORx IB."""
    from ib_async import MarketOrder, Stock
    from ib_async.order import OrderStatus, Trade
    w = rx.ib.wrapper
    trade = Trade(Stock('F', 'SMART', 'USD'), MarketOrder('SELL', 1, orderId=42),
                  OrderStatus(orderId=42, status='PreSubmitted'))
    w.trades[(w.clientId, 42)] = trade
    w.error(42, 10349, 'Order TIF was set to DAY based on order preset.', '')
    assert trade.orderStatus.status == 'PreSubmitted'


# --------------------------------------------------------------------------
# IBHistoryWorker uses the same table
# --------------------------------------------------------------------------

def test_history_worker_uses_central_levels(caplog):
    from trader.listeners.ib_history_worker import IBHistoryWorker
    worker = IBHistoryWorker('127.0.0.1', 1, 2)
    caplog.set_level(logging.DEBUG, logger='ib_history')
    worker._IBHistoryWorker__handle_error(-1, 2103, 'Market data farm connection is broken:afarm', None)
    worker._IBHistoryWorker__handle_error(9, 200, 'No security definition', None)
    levels = [r.levelno for r in caplog.records if r.name == 'ib_history']
    assert levels == [logging.INFO, logging.ERROR]
    assert isinstance(worker.ib_client.wrapper._logger, ib_informational._HandledErrorLogger)


@pytest.mark.parametrize('code', sorted(NOTICES_ABOUT_A_LIVE_ORDER))
def test_what_the_new_level_of_the_five_means_on_the_history_connection(caplog, code):
    """The history worker records a message as the failure of the request it
    is running exactly when the message is logged at ERROR (the level is all
    that rule reads). The five are ORDER messages - IB sends them to the
    client that placed the order, and the history worker places none - so
    none of them is expected there. Should one arrive, it is logged at
    WARNING and, like every other message below ERROR, not held against the
    request; until decision 48 it was. A failure of the request itself (200)
    is recorded as before."""
    from trader.listeners.ib_history_worker import IBHistoryWorker
    worker = IBHistoryWorker('127.0.0.1', 1, 2)
    caplog.set_level(logging.DEBUG, logger='ib_history')
    worker._IBHistoryWorker__handle_error(9, code, NOTICES_ABOUT_A_LIVE_ORDER[code], None)
    assert [r.levelno for r in caplog.records if r.name == 'ib_history'] == [logging.WARNING]
    assert worker.error_code == 0 and worker.error_string == ''
    worker._IBHistoryWorker__handle_error(9, 200, 'No security definition', None)
    assert (worker.error_code, worker.error_string) == (200, 'No security definition')


# --------------------------------------------------------------------------
# The listener storage layout must be READ, whichever eventkit is installed
# --------------------------------------------------------------------------
#
# `aeventkit` (ib_async's dependency) and the legacy `eventkit` both install a
# top-level `eventkit` package with different slot layouts. The snapshot used
# to read only one and swallow the AttributeError on the other, so a reconnect
# restored nothing and the service ran on with no IB handlers at all.

class _LegacyEvent:
    """eventkit 1.x layout: ``_slots`` is a list of ``[obj, weakref, func]``."""

    def __init__(self, slots):
        self._slots = slots


class _Owner:
    def method(self, *args):
        return args


def test_event_slots_reads_the_legacy_list_layout():
    import weakref
    owner = _Owner()
    event = _LegacyEvent([[None, weakref.ref(owner), _Owner.method]])
    ((obj, weak, func),) = _event_slots(event)
    assert obj is None and weak() is owner and func is _Owner.method


def test_event_slots_reads_the_installed_layout():
    from eventkit import Event
    owner = _Owner()
    event = Event('probe')
    event += owner.method
    ((_obj, weak, func),) = _event_slots(event)
    assert weak() is owner and func is _Owner.method


def test_unreadable_slot_layout_raises_instead_of_restoring_nothing(rx):
    class _Opaque:
        _slots = 42          # not iterable: a layout this code has never seen

    with pytest.raises(EventLayoutError):
        _event_slots(_Opaque())
    rx.ib.errorEvent = _Opaque()
    with pytest.raises(EventLayoutError):
        _snapshot_event_handlers(rx.ib)


def test_the_installed_eventkit_is_the_one_ib_async_depends_on():
    """Pin the dependency itself: the legacy `eventkit` distribution must not be
    installed next to `aeventkit` (they overwrite each other's files)."""
    import importlib.metadata as md
    installed = {(d.metadata['Name'] or '').lower() for d in md.distributions()}
    assert 'aeventkit' in installed
    assert 'eventkit' not in installed, (
        'the legacy `eventkit` distribution is installed alongside `aeventkit`; '
        'both provide the `eventkit` package and install order decides which wins')


# ---- the connection came back (2026-12-21)

def test_connectivity_restored_with_nothing_lost_is_a_warning_and_the_loss_stays_an_error():
    """Seen on the paper gateway: a 30 s loss of the gateway's IBKR connection
    that healed by itself left the loss (1100) AND its repair (1102) in
    errors_<ts>.log, twice each. The repair is good news: WARNING. The loss,
    and a restore that LOST data (1101: it forces the reconnect path), stay
    ERROR."""
    restored = ('Connectivity between IBKR and Trader Workstation has been restored - data maintained. '
                'All data farms are connected: afarm; usfarm; apachmds; secdefil.')
    assert ib_log_level(1102, restored) == logging.WARNING
    assert ib_log_level(1102, '') == logging.WARNING
    assert ib_log_level(1100, 'Connectivity between IBKR and Trader Workstation has been lost.') == logging.ERROR
    assert ib_log_level(1101, 'Connectivity between IBKR and TWS has been restored - data lost.') == logging.ERROR


def test_a_restore_message_says_nothing_about_an_order():
    """The level tables have a second reader, the verdict on a new order:
    1102 joined a table of its own so that it stays outside that rule."""
    from trader.listeners.ib_informational import INFO_CODES, RESTORED_CODES, WARNING_CODES, is_live_order_notice
    assert RESTORED_CODES == frozenset({1102})
    assert not RESTORED_CODES & (INFO_CODES | WARNING_CODES)
    assert not is_live_order_notice(1102, 'Connectivity between IBKR and Trader Workstation has been restored')
