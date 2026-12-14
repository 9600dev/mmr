"""BUG-439: the account PnL request is cancelled only while IB still has it.

Every time the socket to the gateway dropped while the account's
profit-and-loss feed was subscribed, the trader's disconnect handler asked the
IB library to cancel that feed's request. The library closes and forgets every
subscription BEFORE it tells its listeners that the socket is gone
(``Client._onSocketDisconnected``), so it answered with

    cancelPnL: No subscription for account <account>, modelCode

at ERROR, once per drop: a line about the account's profit-and-loss feed that
describes no fault. The same line followed a request whose send the library
refused, because it unregisters such a request itself
(``SubscriptionRegistry.sending``).

``Trader._invalidate_account_pnl`` now asks the IB object whether the request
is still registered - ``IB.pnl``, the reader ``_account_pnl_is_current``
already goes by - and cancels only when it is. What is held here:

  1. a socket drop logs no ``cancelPnL`` ERROR (fails on the old code: one
     line per drop);
  2. a request still registered on a CONNECTED object is cancelled exactly as
     before: the cancel reaches the gateway and the library no longer lists
     the subscription;
  3. after a request whose send was refused, the cleanup logs no ERROR and the
     next subscription registers a fresh request and reads its own object;
  4. the daily figure is not evaluable after any invalidation, and it is
     withdrawn BEFORE the library is asked or told anything;
  5. an IB object that cannot say what it has registered is cancelled on as
     before, and a cancel that really fails is still the WARNING it was.

The first three run on the real stack (``tests/reconnect_harness.py``): a real
``Trader`` and ``IBAIORx`` over real ib_async, so an ib_async upgrade that
changes what a socket loss leaves registered fails here. No broker, account or
service is contacted.
"""
import logging
from types import SimpleNamespace

import pytest
from eventkit import Event
from ib_async import PnL

from reconnect_harness import ACCOUNT, LinkWorld
from trader.trading.trading_runtime import Trader

CLEANUP_FAILED = 'account PnL request cleanup failed'


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch)
    yield world
    world.close()


class _LibraryErrors(logging.Handler):
    """ERROR lines of the IB library's own logger. Read at the logger itself:
    in production it does not propagate (config_defaults/logging.yaml), so the
    root logger is not where this line is seen."""

    def __init__(self):
        super().__init__(level=logging.ERROR)
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage())

    def about_the_pnl_cancel(self):
        return [line for line in self.lines if 'cancelPnL' in line]


@pytest.fixture
def library_errors():
    handler = _LibraryErrors()
    library = logging.getLogger('ib_async.ib')
    level = library.level
    library.addHandler(handler)
    if library.getEffectiveLevel() > logging.ERROR:
        library.setLevel(logging.ERROR)
    yield handler
    library.removeHandler(handler)
    library.setLevel(level)


def _reconnect(world) -> None:
    world.drop()
    world.reconnected()


# ------------------------------------------------------------------ 1. the socket drop

def test_a_socket_drop_logs_no_error_about_a_pnl_cancel(world, library_errors):
    world.start()
    assert world.ib.pnl(ACCOUNT, '') != [], 'the account PnL feed is subscribed before the drop'
    for _ in range(3):
        _reconnect(world)
    assert library_errors.about_the_pnl_cancel() == []
    # ... and each connection was asked for the account's feed again.
    assert [len(session.asked('pnl')) for session in world.gateway.sessions] == [1, 1, 1, 1]
    assert world.ib.pnl(ACCOUNT, '') != []


def test_nothing_is_cancelled_on_a_socket_that_is_gone(world, library_errors):
    world.start()
    first = world.gateway.session
    world.drop()
    world.settle()
    assert first.asked('cancelPnl') == []
    assert library_errors.about_the_pnl_cancel() == []
    assert world.trader._read_account_daily_pnl() == (0.0, False)
    assert world.trader._account_pnl_subscription is None
    world.reconnected()


# ------------------------------------------------------------------ 2. still registered: cancelled

def test_a_request_registered_on_a_connected_object_is_cancelled(world, library_errors):
    world.start()
    session = world.gateway.session
    assert world.ib.isConnected() is True
    assert world.ib.pnl(ACCOUNT, '') != []
    world.trader._invalidate_account_pnl()
    world.settle()
    assert len(session.asked('cancelPnl')) == 1
    assert world.ib.pnl(ACCOUNT, '') == []
    assert library_errors.about_the_pnl_cancel() == []
    assert world.trader._read_account_daily_pnl() == (0.0, False)


def test_a_second_invalidation_cancels_nothing_more(world, library_errors):
    world.start()
    session = world.gateway.session
    world.trader._invalidate_account_pnl()
    world.trader._invalidate_account_pnl()
    world.settle()
    assert len(session.asked('cancelPnl')) == 1
    assert library_errors.about_the_pnl_cancel() == []


# ------------------------------------------------------------------ 3. a send the library refused

def test_after_a_refused_send_nothing_is_logged_and_the_next_request_is_fresh(
        world, library_errors, monkeypatch, caplog):
    world.start()
    trader, ib, session = world.trader, world.ib, world.gateway.session
    trader._invalidate_account_pnl()            # the request setup made; cancelled, as in (2)
    world.settle()
    assert ib.pnl(ACCOUNT, '') == []

    def refused(*args, **kwargs):
        raise ConnectionError('the request was not sent')

    with monkeypatch.context() as patch:
        patch.setattr(ib.client, 'reqPnL', refused)
        with caplog.at_level(logging.WARNING):
            trader._ensure_account_pnl_subscription()
    # The library unregistered the request it could not send; there is
    # nothing to cancel, and asking it to is what logged the false ERROR.
    assert ib.pnl(ACCOUNT, '') == []
    assert library_errors.about_the_pnl_cancel() == []
    assert not [r for r in caplog.records if CLEANUP_FAILED in r.getMessage()]
    assert [r.getMessage() for r in caplog.records
            if 'account PnL subscription unavailable' in r.getMessage()]
    assert trader._read_account_daily_pnl() == (0.0, False)

    before = len(session.asked('pnl'))
    trader._ensure_account_pnl_subscription()
    world.settle()
    assert len(session.asked('pnl')) == before + 1
    subscription = trader._account_pnl_subscription
    assert subscription is not None and subscription.pnl is not None
    assert [item for item in ib.pnl(ACCOUNT, '') if item is subscription.pnl]
    assert len(session.asked('cancelPnl')) == 1         # only the one of (2)


# ------------------------------------------------------------------ 4. readiness goes first

def test_the_daily_figure_is_withdrawn_before_the_library_is_asked_or_told(world, monkeypatch):
    world.start()
    trader, ib = world.trader, world.ib
    seen = []

    def state(step):
        seen.append((step, trader._account_pnl_subscription, trader._read_account_daily_pnl()))

    listed, cancel = ib.pnl, ib.cancelPnL

    def pnl(*args, **kwargs):
        state('asked')
        return listed(*args, **kwargs)

    def cancel_pnl(*args, **kwargs):
        state('cancelled')
        return cancel(*args, **kwargs)

    monkeypatch.setattr(ib, 'pnl', pnl)
    monkeypatch.setattr(ib, 'cancelPnL', cancel_pnl)
    trader._invalidate_account_pnl()
    assert [step for step, _, _ in seen] == ['asked', 'cancelled']
    assert all(subscription is None and figure == (0.0, False) for _, subscription, figure in seen)


# ------------------------------------------------------------------ 5. an object that cannot say

class _OpaqueIB:
    """An IB object whose registry cannot be read (``pnl`` as given)."""

    def __init__(self, pnl, cancel_fails=False):
        self.pnlEvent = Event('pnlEvent')
        self._pnl = pnl
        self.cancel_fails = cancel_fails
        self.cancelled = []
        self.item = None

    def isConnected(self):
        return True

    def reqPnL(self, account, modelCode=''):
        self.item = PnL(account=account, modelCode=modelCode)
        return self.item

    def pnl(self, account='', modelCode=''):
        return self._pnl(self)

    def cancelPnL(self, account, modelCode=''):
        self.cancelled.append((account, modelCode))
        if self.cancel_fails:
            raise ConnectionError('socket closed')


def _trader_on(ib):
    trader = object.__new__(Trader)
    trader.ib_account = ACCOUNT
    trader.client = SimpleNamespace(ib=ib)
    trader._ib_upstream_connected = True
    trader._ib_upstream_error = ''
    trader._main_loop = None
    return trader


def _unreadable(ib):
    raise RuntimeError('the registry cannot be read')


@pytest.mark.parametrize('answer', [_unreadable, lambda ib: None, lambda ib: 7],
                         ids=['raises', 'none', 'not-a-list'])
def test_an_object_that_cannot_say_what_is_registered_is_cancelled_on_as_before(answer, caplog):
    registered = []
    ib = _OpaqueIB(lambda ib: registered[0](ib) if registered else [ib.item])
    trader = _trader_on(ib)
    trader._ensure_account_pnl_subscription()
    assert trader._account_pnl_subscription is not None
    registered.append(answer)
    with caplog.at_level(logging.WARNING):
        trader._invalidate_account_pnl()
    assert ib.cancelled == [(ACCOUNT, '')]
    assert trader._read_account_daily_pnl() == (0.0, False)
    assert not [r for r in caplog.records if CLEANUP_FAILED in r.getMessage()]


def test_a_cancel_that_really_fails_is_still_reported(caplog):
    ib = _OpaqueIB(lambda ib: [ib.item], cancel_fails=True)
    trader = _trader_on(ib)
    trader._ensure_account_pnl_subscription()
    with caplog.at_level(logging.WARNING):
        trader._invalidate_account_pnl()
    assert ib.cancelled == [(ACCOUNT, '')]
    failures = [r for r in caplog.records if CLEANUP_FAILED in r.getMessage()]
    assert len(failures) == 1 and failures[0].levelno == logging.WARNING
    assert 'socket closed' in failures[0].getMessage()
    assert trader._read_account_daily_pnl() == (0.0, False)


def test_only_the_exact_account_request_counts_as_registered():
    """``IB.pnl(account, '')`` also lists the account's MODEL subscriptions
    (an empty model code does not filter); ``cancelPnL(account, '')`` cancels
    only the one with no model. A model subset is not this request."""
    ib = _OpaqueIB(lambda ib: [ib.item])
    trader = _trader_on(ib)
    trader._ensure_account_pnl_subscription()
    ib._pnl = lambda ib: [PnL(account=ACCOUNT, modelCode='a-model'), PnL(account='DU_OTHER', modelCode='')]
    trader._invalidate_account_pnl()
    assert ib.cancelled == []
