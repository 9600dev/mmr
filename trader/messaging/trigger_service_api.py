"""What trigger_service answers (port 42007). None of it places, changes or cancels an order, or touches a
trading service: an agent's own triggers and its own inbox."""

from trader.messaging.clientserver import RPCHandler, rpcmethod
from typing import Any, Optional


class TriggerServiceApi(RPCHandler):
    def __init__(self, service: Any):
        self.service = service

    @rpcmethod
    async def register(self, agent: str, name: str, spec: dict) -> dict:
        return await self.service.register(agent, name, spec)

    @rpcmethod
    async def unregister(self, agent: str, name: str) -> dict:
        return await self.service.unregister(agent, name)

    @rpcmethod
    async def wait(self, agent: str, reader: str, done: Optional[int] = None, outcome: str = '', timeout_s: float = 0.0, new: bool = True) -> dict:
        return await self.service.wait(agent, reader, done, outcome, timeout_s, new)

    @rpcmethod
    async def begin(self, agent: str, call: int, reader: str) -> bool:
        return await self.service.begin(agent, call, reader)

    @rpcmethod
    async def finish(self, agent: str, call: int, reader: str, outcome: str = '') -> bool:
        return await self.service.finish(agent, call, reader, outcome)

    @rpcmethod
    async def hold(self, agent: str, reader: str, comes: bool = False) -> bool:
        return await self.service.hold(agent, reader, comes)

    @rpcmethod
    async def leave(self, agent: str, reader: str) -> bool:
        return await self.service.leave(agent, reader)

    @rpcmethod
    async def reads(self, agent: str, reader: str) -> bool:
        return await self.service.reads(agent, reader)

    @rpcmethod
    async def listed(self, agent: Optional[str] = None, everything: bool = False) -> dict:
        return await self.service.listed(agent, everything)

    @rpcmethod
    async def calls(self, agent: Optional[str] = None, limit: int = 20) -> list:
        return await self.service.calls(agent, limit)

    @rpcmethod
    async def limit(self, agent: str, max_per_day: Optional[int] = None, min_gap_s: Optional[float] = None) -> dict:
        return await self.service.limit(agent, max_per_day, min_gap_s)
