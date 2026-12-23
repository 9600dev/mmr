from enum import Enum
from eventkit import Event
from functools import wraps
from reactivex.disposable import Disposable
from reactivex.observable import Observable
from reactivex.observer import Observer
from reactivex.subject import Subject
from typing import Awaitable, Callable, cast, Generic, List, Optional, TypeVar, Union

import asyncio
import functools
import reactivex.abc as abc


# With reactivex you subscribe observers to observables
TSource = TypeVar('TSource')
TResult = TypeVar('TResult')
TKey = TypeVar('TKey')
Any = TypeVar('Any')


class SuccessFailEnum(Enum):
    SUCCESS = 0
    FAIL = 1

    def __str__(self):
        if self.value == 0: return 'SUCCESS'
        if self.value == 1: return 'FAIL'


class AnonymousObserver(Observer[TSource]):
    def __init__(
        self,
        on_next: Optional[Callable[[TSource], None]] = None,
        on_error: Optional[Callable[[Exception], None]] = None,
        on_completed: Optional[Callable[[], None]] = None
    ):
        self._on_next = on_next
        self._on_error = on_error
        self._on_completed = on_completed

    def on_next(self, value: TSource):
        if self._on_next is not None:
            self._on_next(value)

    def on_error(self, error: Exception):
        if self._on_error is not None:
            self._on_error(error)

    def on_completed(self):
        if self._on_completed is not None:
            self._on_completed()


class PrintObserver(AnonymousObserver):
    def __init__(self, prefix: str = ''):
        super().__init__(
            on_next=lambda x: print(prefix, x),
            on_error=lambda x: print(prefix, x),
            on_completed=lambda: print(prefix, 'completed')
        )


# The class of a refusal (``SuccessFail.refusal_class``, or the attribute of
# that name on a raised refusal): what kind of "no" it is, said by the code
# that words it and not read back out of its words.
REFUSAL_PLAIN = 'PLAIN'                 # final for its request id
REFUSAL_DEFERRED = 'DEFERRED'           # other orders hold the shares right now
REFUSAL_UNEVALUABLE = 'UNEVALUABLE'     # an input could not be read
REFUSAL_CLASSES = (REFUSAL_PLAIN, REFUSAL_DEFERRED, REFUSAL_UNEVALUABLE)


def _plain(value) -> bool:
    """Is ``value`` one the wire carries whatever its allowlist says?"""
    if value is None or type(value) in (bool, int, float, str, bytes):
        return True
    if type(value) in (list, tuple, set, frozenset):
        return all(_plain(item) for item in value)
    if type(value) is dict:
        return all(_plain(key) and _plain(item) for key, item in value.items())
    return False


def args_as_carried(args) -> tuple:
    """An exception's arguments as a client can read them: each one that is not
    a plain value as its text.

    IB's own refusals are raised as ``Exception(IBAIORxError(...))``. That
    class is not on the wire's allowlist, so the client refused the WHOLE reply
    and reported "outcome UNKNOWN" for a quote IB had refused in a second
    (found 2026-12-22). The text of an exception with one argument is that
    argument's text, so what is read is what was raised."""
    return tuple(arg if _plain(arg) else str(arg) for arg in args)


class SuccessFail(Generic[TSource]):
    def __init__(self, success_fail: SuccessFailEnum, error=None, exception=None, obj: Optional[TSource] = None, disposable=None):
        self.success_fail = success_fail
        self.error = error
        self.exception = exception
        self.obj: Optional[TSource] = obj
        self.disposable = disposable
        # Non-fatal facts about a SUCCESS the caller must see (e.g. working
        # exits a placement cancelled to stay within the position).
        self.warnings: list = []
        # A FAILURE that provably sent nothing to the broker (it failed before
        # the placement call, or the server refused cleanly and reserved no
        # order). Callers that must tell "refused" from "unknown" read this
        # instead of guessing from the wording of the error.
        self.not_submitted: bool = False
        # What the trader FILED for the request this reply answers: the
        # status it has just written to its order journal - 'SUBMITTED',
        # 'PARTIAL' (the closing part of an order through zero placed, its
        # opening part refused), 'UNKNOWN', 'RETRYABLE' (refused; the same
        # request id may be asked again) or 'REJECTED'. None: the reply
        # states none (a reply that never came from the intent journal - a
        # lost reply, a timeout, a refusal made before a request id was
        # claimed), and a reader falls back on what it did before the field
        # existed. Readers take this before any word of ``error`` (BUG-180).
        self.journal_status: Optional[str] = None
        # The class of a refusal, stated by the code that WORDS it:
        # REFUSAL_PLAIN, REFUSAL_DEFERRED or REFUSAL_UNEVALUABLE. None: not
        # stated, and the trader reads the refusal's words as before. It is
        # stated where a refusal's sentence holds text the caller supplied (a
        # contract's symbol, an owner's name), which must never be read as
        # the trader's own marker.
        self.refusal_class: Optional[str] = None

    @staticmethod
    def never_sent(error=None, exception=None) -> 'SuccessFail':
        result = SuccessFail(SuccessFailEnum.FAIL, error=error, exception=exception)
        result.not_submitted = True
        return result

    def __getstate__(self) -> dict:
        # The reply crosses RPC through a restricted unpickler that refuses
        # exception classes outside its allowlist (deal contract errors,
        # duckdb, sqlite3, zmq, pydantic...). Shipping such an object made the
        # client unable to decode the WHOLE reply, which it reported as a
        # timeout — "outcome UNKNOWN" for a failure the server had stated
        # plainly. Carry non-builtin exceptions as their text instead.
        state = dict(self.__dict__)
        exception = state.get('exception')
        if isinstance(exception, BaseException):
            if type(exception).__module__ != 'builtins':
                state['exception'] = RuntimeError(f'{type(exception).__name__}: {exception}')
            elif not _plain(exception.args) or not _plain(vars(exception)):
                # A builtin one is refused just the same for what it HOLDS.
                try:
                    state['exception'] = type(exception)(*args_as_carried(exception.args))
                except Exception:
                    state['exception'] = RuntimeError(f'{type(exception).__name__}: {exception}')
        return state

    @staticmethod
    def success(obj: Optional[TSource] = None):
        return SuccessFail(SuccessFailEnum.SUCCESS, obj=obj)

    @staticmethod
    def fail(error=None, exception=None):
        return SuccessFail(SuccessFailEnum.FAIL, error=error, exception=exception)

    def __str__(self):
        return '{}: obj: {}, error: {}'.format(self.success_fail, self.obj, self.error)

    def __repr__(self):
        return self.__str__()

    def is_success(self):
        return self.success_fail == SuccessFailEnum.SUCCESS

_T_out = TypeVar('_T_out')

class SuccessFailObservable(Observable[SuccessFail], Disposable):
    def __init__(self, success_fail: Optional[SuccessFail] = None):
        super().__init__()
        self.success_fail = success_fail
        self.is_disposed: bool = False
        self.observer: Optional[Observer] = None

    def success(self):
        if not self.is_disposed and self.observer:
            # self.observer.on_next(SuccessFail(SuccessFailEnum.SUCCESS))
            # self.observer.on_completed()
            self.observer.on_next(SuccessFail(SuccessFailEnum.SUCCESS))
            self.observer.on_completed()

    def failure(self, success_fail: SuccessFail):
        if not self.is_disposed and self.observer:
            self.observer.on_next(success_fail)
            self.observer.on_completed()

    def subscribe(
        self,
        on_next: Optional[
            Union[abc.ObserverBase[SuccessFail], abc.OnNext[SuccessFail], None]
        ] = None,
        on_error: Optional[abc.OnError] = None,
        on_completed: Optional[abc.OnCompleted] = None,
        *,
        scheduler: Optional[abc.SchedulerBase] = None,
    ) -> abc.DisposableBase:

        def disposer() -> None:
            self.observer = None

        if self.success_fail:
            if isinstance(on_next, abc.ObservableBase):
                on_next.on_next(self.success_fail)
                on_next.on_completed()
            if on_next: on_next(self.success_fail)  # type: ignore
            if on_completed: on_completed()

            return Disposable()
        else:
            self.observer = on_next  # type: ignore
            return Disposable(disposer)


class EventSubject(Subject[TSource]):
    def __init__(self, eventkit_event: Optional[Union[Event, List[Event]]] = None):
        super().__init__()
        self.eventkit_event: List[Event] = []
        if eventkit_event and type(eventkit_event) is list:
            self.eventkit_event = eventkit_event
            for e in eventkit_event:
                e += self.on_eventkit_update
        elif eventkit_event and type(eventkit_event) is Event:
            self.eventkit_event += [eventkit_event]
            e = cast(Event, eventkit_event)
            e += self.on_eventkit_update

    async def subscribe_to_eventkit_event(self, eventkit: Union[List[Event], Event]) -> None:
        """Connect this subject to an eventkit event, or to each event of a
        list - ONCE: an event this subject is already connected to is left as
        it is.

        eventkit invokes a listener as many times as it was connected, and
        Trader.setup_subscriptions calls this for the order book on every
        (re)connect. The book is on the events of the current IB object
        before that call in two cases: after a reconnect, because
        IBAIORx.connect_async carries the old object's handlers to the new
        one, and when the reconnect loop runs a failed setup again on the
        same connection. Connected unconditionally, the book was then on
        newOrderEvent, openOrderEvent, orderModifyEvent and cancelOrderEvent
        twice after every reconnect and once more for every retried setup,
        and each such event was entered in the book and published that often.

        "Already connected" is eventkit's own membership test: this OBJECT
        with this function. It must not be narrowed to the function alone.
        The wrapper's trade stream is another EventSubject on
        orderStatusEvent with the same function, and the carry-over, which
        does de-duplicate by function, drops the book from that event on
        every reconnect: this call is what puts it back. For the same reason
        the call in setup_subscriptions cannot be removed in favour of the
        carry-over.
        """
        if type(eventkit) is Event:
            self.eventkit_event += [eventkit]
            eventkit = cast(Event, eventkit)
            if self.on_eventkit_update not in eventkit:
                eventkit += self.on_eventkit_update
        elif type(eventkit) is list:
            for e in eventkit:
                if self.on_eventkit_update not in e:
                    e += self.on_eventkit_update

    async def call_event_subscriber(self, awaitable_event_subscriber: Awaitable[TSource], asend_result: bool = True):
        result = await awaitable_event_subscriber
        # todo this doesn't feel right. I want isinstance(result, TSource) but that doesn't work
        if result and asend_result:
            self.on_next(result)
            return result
        if result:
            return result

    def call_event_subscriber_sync(self, callable_lambda: Callable, asend_result: bool = True) -> Optional[TSource]:
        result = callable_lambda()
        if result and asend_result:
            self.on_next(result)
            return result
        if result:
            return result
        return None

    async def call_cancel_subscription(self, awaitable_canceller: Awaitable):
        await awaitable_canceller
        self.on_completed()

    def call_cancel_subscription_sync(self, callable_lambda: Callable):
        callable_lambda()
        self.on_completed()

    def on_eventkit_update(self, e: TSource, *args):
        # MUST be sync. eventkit accepts async callbacks but schedules them
        # via asyncio.ensure_future on whatever loop is running at fire
        # time — if the loop that was active at registration time has gone
        # (e.g. the IBAIORx instance was built before the trader's run-loop
        # started, or the loop was replaced during a reconnect), eventkit
        # silently drops the events. Observed: pendingTickersEvent fires
        # but no downstream subscriber sees the ticks. Making the handler
        # sync sidesteps the scheduling entirely — Subject.on_next is
        # thread-safe for our usage (single producer thread).
        self.on_next(e)


def awaitify(sync_func):
    @wraps(sync_func)
    async def async_func(*args, **kwargs):
        return sync_func(*args, **kwargs)
    return async_func


class ObservableIterHelper():
    def __init__(self, loop):
        self.loop = loop

    def from_aiter(self, iter):
        from reactivex import create

        def on_subscribe(observer, scheduler):
            async def _aio_sub():
                try:
                    async for i in iter:
                        observer.on_next(i)
                    self.loop.call_soon(observer.on_completed)
                except Exception as e:
                    self.loop.call_soon(functools.partial(observer.on_error, e))

            task = asyncio.ensure_future(_aio_sub(), loop=self.loop)
            return Disposable(lambda: task.cancel())  # type: ignore

        return create(on_subscribe)


