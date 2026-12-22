"""A strategy_service that does not answer does not stop trader_service's own work.

trader_service forwards the strategy controls and an operator's close of a
strategy holding to strategy_service, each in a worker thread that waits for the
answer (20 to 120 s when there is none). Those were threads of the event loop's
default pool - 18 in the container - which also decodes every RPC request and
writes the order journal. With 18 forwards waiting no request was decoded and an
order already admitted could not write its claim.

The forwards have threads of their own now, one for each request the server
serves at a time, so none of them waits for a thread either: an operator's close
that is forwarded starts at once, as it did.
"""
import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from trader.messaging.clientserver import RPCServer
from trader.trading.trading_runtime import Trader

DEFAULT_POOL = 2

FORWARDS = {
    'enable_strategy': ('orb',),
    'disable_strategy': ('orb',),
    'get_strategies': (),
    'reload_strategies': (),
    'adopt_legacy_holding': ('orb', 4391),
    'list_execution_intents': (),
    'list_strategy_holdings': (),
    'close_strategy_holding': ('orb', 4391),
    'resolve_execution_intent': ('intent', 'why'),
}


class _SilentStrategyService:
    """Every call waits until the test lets it go."""

    def __init__(self):
        self.answered = threading.Event()
        self.waiting = 0
        self._lock = threading.Lock()

    def rpc(self, timeout=None):
        return self

    def __getattr__(self, method):
        def call(*args, **kwargs):
            with self._lock:
                self.waiting += 1
            assert self.answered.wait(30)
            return []
        return call


async def _until(condition, within_s=10.0):
    deadline = asyncio.get_running_loop().time() + within_s
    while not condition() and asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(0.01)
    return condition()


def _with_a_silent_strategy_service(scenario):
    service = _SilentStrategyService()
    trader = object.__new__(Trader)
    trader.zmq_strategy_client = service

    async def main():
        asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(DEFAULT_POOL))
        try:
            return await scenario(trader, service)
        finally:
            service.answered.set()

    return asyncio.run(main())


@pytest.mark.parametrize('method', sorted(FORWARDS))
def test_waiting_forwards_leave_the_threads_every_request_and_the_journal_use(method):
    async def scenario(trader, service):
        calls = [asyncio.ensure_future(getattr(trader, method)(*FORWARDS[method])) for _ in range(DEFAULT_POOL + 1)]
        assert await _until(lambda: service.waiting >= DEFAULT_POOL)
        # what RPCServer._dispatch and the order journal ask for
        assert await asyncio.wait_for(asyncio.to_thread(lambda: 'decoded'), 5) == 'decoded'
        service.answered.set()
        return await asyncio.gather(*calls)

    assert len(_with_a_silent_strategy_service(scenario)) == DEFAULT_POOL + 1


def test_no_forward_waits_for_a_thread_however_many_requests_are_being_served():
    """An operator's close among the most requests the server can hold is handed over at once."""
    async def scenario(trader, service):
        calls = [asyncio.ensure_future(trader.get_strategies()) for _ in range(RPCServer.REQUEST_SLOTS - 1)]
        calls.append(asyncio.ensure_future(trader.close_strategy_holding('orb', 4391)))
        assert await _until(lambda: service.waiting == RPCServer.REQUEST_SLOTS), service.waiting
        service.answered.set()
        return await asyncio.gather(*calls)

    assert len(_with_a_silent_strategy_service(scenario)) == RPCServer.REQUEST_SLOTS
