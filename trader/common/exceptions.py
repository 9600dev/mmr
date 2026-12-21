from trader.common.logging_helper import get_callstack, log_method, setup_logging
from typing import cast, List, Optional, TYPE_CHECKING


if TYPE_CHECKING:
    from trader.trading.trading_runtime import Trader

import datetime as dt


logging = setup_logging(module_name='trading_runtime')


def trader_exception(trader: 'Trader', exception_type: type, message: str, inner: Optional[Exception] = None) -> Exception:
    # todo use reflection here to automatically populate trader runtime vars that we care about
    # given a particular exception type
    data = trader.data if hasattr(trader, 'data') else None
    client = trader.client.is_connected() if hasattr(trader, 'client') else False
    last_connect_time = trader.last_connect_time if hasattr(trader, 'last_connect_time') else dt.datetime.min

    # Argument order must match TraderException.__init__:
    # (message, storage_connected, ib_connected, startup_time, last_connect_time,
    #  inner, call_stack). The old call shifted everything by one, so every
    # exception's `.message` was actually the storage-connected bool.
    exception = exception_type(
        message,
        data is not None,
        client,
        trader.startup_time,
        last_connect_time,
        inner,
        get_callstack(10)
    )
    # ONE line in the log. The error's own text is several lines (the message,
    # the two times, the two flags, a call stack: what the CALLER is answered,
    # unchanged), and logged as it stood every refusal was a multi-line ERROR
    # whose first line said only `place_order()`: 23 of them for the 23 orders
    # asked during one two-second outage (paper stack, 2026-12-20). The call
    # stack goes to DEBUG; nothing reads either record to decide anything.
    logging.error(diagnosis_on_one_line(exception))
    stack = getattr(exception, 'call_stack', None)
    if stack:
        logging.debug('call stack of the refusal above (%s): %s', message, ' <- '.join(str(line) for line in stack))
    return cast(Exception, exception)


def diagnosis_on_one_line(exception: Exception) -> str:
    """What a ``TraderException`` says, on one line and with the cause first.

    ``place_order(): <inner error>; ib_connected: False; storage_connected:
    True; last_connect_time: ...; startup_time: ...`` - the same facts as its
    multi-line text, without the call stack. An error that is not one of ours
    is its own text on one line.
    """
    def flat(value) -> str:
        return ' '.join(str(value).split())
    if not isinstance(exception, TraderException):
        return flat(exception)
    inner = getattr(exception, 'inner', None)
    parts = [flat(exception.message) + (f': {type(inner).__name__}: {flat(inner)}' if inner is not None else ''),
             f'ib_connected: {exception.ib_connected}', f'storage_connected: {exception.storage_connected}',
             f'last_connect_time: {exception.last_connect_time}', f'startup_time: {exception.startup_time}']
    return '; '.join(parts)


class TraderException(Exception):
    def __init__(
        self,
        message: str,
        storage_connected: bool,
        ib_connected: bool,
        startup_time: dt.datetime,
        last_connect_time: dt.datetime,
        inner: Optional[Exception] = None,
        call_stack: Optional[List[str]] = None,
    ):
        super().__init__(message, storage_connected, ib_connected, startup_time, last_connect_time, inner, call_stack)
        self.message = message
        self.storage_connected = storage_connected
        self.ib_connected = ib_connected
        self.startup_time = startup_time
        self.last_connect_time = last_connect_time
        self.inner = inner
        self.call_stack = call_stack

    def __str__(self):
        # The values are given in the order the text names them: storage, then
        # IB. They were given the other way round (BUG-430), so a refusal
        # raised while the gateway link was down read "storage_connected:
        # False / ib_connected: True" and sent its reader to the database.
        builder = '{}\nstartup_time: {}\nlast_connect_time: {}\nstorage_connected: {}\nib_connected: {}\n'.format(
            self.message, self.startup_time, self.last_connect_time, self.storage_connected, self.ib_connected
        )
        if self.call_stack:
            builder += 'call_stack:\n'
            for line in self.call_stack:
                builder += '    {}\n'.format(line)
        if self.inner:
            builder += 'inner_exception:\n'
            builder += '    {}: {}'.format(str(type(self.inner)), str(self.inner))
        return builder

class TraderConnectionException(TraderException):
    def __init__(
        self,
        message: str,
        storage_connected: bool,
        ib_connected: bool,
        startup_time: dt.datetime,
        last_connect_time: dt.datetime,
        inner: Optional[Exception] = None,
        call_stack: Optional[List[str]] = None,
    ):
        super().__init__(
            message,
            storage_connected,
            ib_connected,
            startup_time,
            last_connect_time,
            inner,
            call_stack
        )
