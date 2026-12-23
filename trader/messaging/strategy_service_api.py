from ib_async.contract import Contract
from ib_async.objects import PnLSingle, PortfolioItem, Position
from ib_async.order import Order, Trade
from ib_async.ticker import Ticker
from reactivex.abc import DisposableBase
from reactivex.disposable import Disposable
from reactivex.observer import Observer
from trader.common.logging_helper import setup_logging
from trader.common.reactivex import SuccessFail, SuccessFailEnum
from trader.data.data_access import PortfolioSummary, SecurityDefinition
from trader.data.universe import Universe
from trader.messaging.clientserver import RPCHandler, rpcmethod
from trader.trading.strategy import Strategy, StrategyConfig, StrategyState
from typing import Dict, List, Optional, Tuple, Union

import trader.strategy.strategy_runtime as runtime
import asyncio


logging = setup_logging(module_name='strategy_service_api')


class StrategyServiceApi(RPCHandler):
    def __init__(self, strategy_runtime):
        self.strategy: runtime.StrategyRuntime = strategy_runtime

    @rpcmethod
    async def enable_strategy(self, name: str) -> SuccessFail[StrategyState]:
        try:
            # find the strategy
            strategy = self.strategy.get_strategy(name)
            if strategy:
                state = await asyncio.to_thread(self.strategy.enable_strategy, name)
                replacement = self.strategy.get_strategy(name)
                if replacement is not None and replacement != strategy:
                    # Owner decision 49: this enable REPLACED the deployment (it
                    # had been loaded disarmed for want of a gauntlet PASS and
                    # the PASS now exists). `_retire_strategy` took the old one
                    # out of every subscriber list and only a reconcile pass
                    # subscribes the new one, so the pass is run here, in the
                    # same act, as the reload RPC runs it: until it has run the
                    # strategy's own code is handed no bar, and a holding would
                    # wait up to 30 s for its strategy's SELL. Here and not in
                    # the runtime's `enable_strategy`: that holds the deployment
                    # lock, the pass makes trader RPCs, and a disable waits on
                    # that lock. An enable that replaced nothing runs no pass,
                    # nor does one whose replacement failed to load (nothing is
                    # there to subscribe; the periodic pass retries the load, as
                    # for every edit). A pass that raises is this call's
                    # failure, as it is the reload's. (`!=`: a Strategy defines
                    # no equality of its own, so this is "another object".)
                    await self.strategy._reconcile()
                if state not in (StrategyState.RUNNING, StrategyState.WAITING_HISTORICAL_DATA):
                    return SuccessFail.fail(error='Strategy could not be enabled; inspect runtime validation errors')
                return SuccessFail.success(state)
            else:
                return SuccessFail.fail(error=self._no_such_strategy(name))
        except Exception as ex:
            return SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)

    def _no_such_strategy(self, name: str) -> str:
        """The refusal for a name no loaded strategy has. It read 'Strategy not
        found or error' for both enable and disable (2026-12-21): it did not say
        which of the two it was, nor what IS loaded."""
        try:
            loaded = sorted(str(getattr(strategy, 'name', '')) for strategy in self.strategy.get_strategies())
        except Exception:
            loaded = []
        known = (f'loaded: {", ".join(name for name in loaded if name)}' if any(loaded)
                 else 'no strategy is loaded')
        return (f'no strategy named {name!r} is loaded in strategy_service ({known}); '
                f'`mmr strategies` lists them')

    @rpcmethod
    async def disable_strategy(self, name: str) -> SuccessFail[StrategyState]:
        try:
            # find the strategy
            strategy = self.strategy.get_strategy(name)
            if strategy:
                state = await asyncio.to_thread(self.strategy.disable_strategy, name)
                return SuccessFail.success(obj=state)
            else:
                return SuccessFail.fail(error=self._no_such_strategy(name))
        except Exception as ex:
            return SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)

    @rpcmethod
    def get_strategies(self) -> List[StrategyConfig]:
        return [StrategyConfig.from_strategy(strategy) for strategy in self.strategy.get_strategies()]

    @rpcmethod
    def runtime_status(self) -> dict:
        """Pipeline-health snapshot (strategy states, ticks_60s per conId,
        dispatched-bar ages, open auto-exec positions). Plain primitives so
        `mmr verify` and container healthchecks can consume it without any
        dataclass deserialization."""
        return self.strategy.runtime_status()

    @rpcmethod
    async def adopt_legacy_holding(self, strategy: str, conid: int,
                                   avg_cost: Optional[float] = None) -> SuccessFail[dict]:
        """Operator-attested ownership for a holding attributed before ownership epochs."""
        executor = getattr(self.strategy, 'auto_executor', None)
        if executor is None:
            return SuccessFail.fail(error='auto-executor is not running in this strategy service')
        try:
            adopted = await asyncio.to_thread(executor.adopt_legacy_holding, strategy, int(conid), avg_cost)
            return SuccessFail.success(obj=adopted)
        except Exception as ex:
            return SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)

    @rpcmethod
    async def list_strategy_holdings(self, conid: Optional[int] = None) -> List[dict]:
        """Holdings the executor attributes to a strategy: ``[{strategy, conid,
        quantity, protective_order_id}]``, optionally for one instrument.
        Read-only (the loop-safe view). An executor-less service holds nothing."""
        executor = getattr(self.strategy, 'auto_executor', None)
        if executor is None:
            return []
        rows = await asyncio.to_thread(executor.managed_positions)
        return [dict(strategy=str(row['strategy_name']), conid=int(row['conid']),
                     quantity=float(row['quantity']), protective_order_id=row.get('protective_order_id'))
                for row in rows if conid is None or int(row['conid']) == int(conid)]

    @rpcmethod
    async def close_strategy_holding(self, strategy: str, conid: int, reason: str = '') -> SuccessFail[dict]:
        """An operator's close of a strategy's holding, carried out BY its
        executor (stop cancelled first, order attributed to the strategy,
        holding retired). An explicit human act; see AutoExecutor.operator_close."""
        executor = getattr(self.strategy, 'auto_executor', None)
        if executor is None:
            return SuccessFail.fail(error='auto-executor is not running in this strategy service')
        try:
            report = await asyncio.to_thread(executor.operator_close, str(strategy), int(conid), str(reason or ''))
            return SuccessFail.success(obj=report)
        except Exception as ex:
            return SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)

    @rpcmethod
    async def list_execution_intents(self, strategy: Optional[str] = None, conid: Optional[int] = None,
                                     active_only: bool = True) -> List[dict]:
        """Executor intents (the SQLite intent journal) as JSON-safe rows.

        Each row carries kind/status/order ids/proposal id, the payload flags
        that matter (attribution_unresolved, never_submitted, operator_resolved,
        deferred_*) and a ``blocking`` sentence saying what the intent holds
        back. Read-only; served even while the worker is busy. An executor-less
        service returns no rows rather than an error so `mmr strategies
        intents` degrades to "nothing to show".
        """
        executor = getattr(self.strategy, 'auto_executor', None)
        if executor is None:
            return []
        return await asyncio.to_thread(executor.list_execution_intents, strategy,
                                       None if conid is None else int(conid), bool(active_only))

    @rpcmethod
    async def resolve_execution_intent(self, intent_id: str, reason: str,
                                       stop_filled: Optional[float] = None) -> SuccessFail[dict]:
        """Operator resolution of an intent that has no broker evidence.

        An explicit human act, never invoked automatically. Runs on the
        executor worker; refused (success False, reason in ``error``) when the
        intent recorded order ids not proven terminal or the intent-scoped
        broker snapshot still shows matching orders.

        ``stop_filled`` (owner decision 1) is stated for one case only: a
        protective stop the trader lists from its journal alone, which the
        broker has not reported on this connection. It is the shares of that
        stop that filled while nobody was listening (0: cancelled unfilled).
        Left out, the call is what it always was.
        """
        executor = getattr(self.strategy, 'auto_executor', None)
        if executor is None:
            return SuccessFail.fail(error='auto-executor is not running in this strategy service')
        if not str(reason or '').strip():
            return SuccessFail.fail(error='operator resolution requires a non-empty reason')
        try:
            if stop_filled is None:
                resolved = await asyncio.to_thread(executor.resolve_execution_intent, str(intent_id), str(reason))
            else:
                resolved = await asyncio.to_thread(executor.resolve_execution_intent, str(intent_id), str(reason),
                                                   stop_filled)
            return SuccessFail.success(obj=resolved)
        except Exception as ex:
            return SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)

    @rpcmethod
    async def reload_strategies(self, recheck_arming: bool = False) -> SuccessFail[List[StrategyConfig]]:
        """``recheck_arming`` (owner decision 49): the operator's own reload,
        as opposed to every other. It lets the loader re-examine a
        strategy that was loaded DISARMED for want of a gauntlet PASS. The
        reload a deploy / undeploy confirms itself with does not send it, so
        deploying one strategy never arms another. The loader is handed the
        keyword only when it is True - exactly ``True``: anything else that
        arrives over the wire is today's reload."""
        try:
            # Explicit reload is an application acknowledgment, independent
            # of filesystem timestamp resolution or periodic reconciliation.
            warnings = []
            try:
                if recheck_arming is True:
                    await asyncio.to_thread(self.strategy.config_loader, self.strategy.strategy_config_file,
                                            recheck_arming=True)
                else:
                    await asyncio.to_thread(self.strategy.config_loader, self.strategy.strategy_config_file)
            except ValueError as ex:
                # The loader's StrategyEntriesRefused (owner decision 22): the
                # file WAS applied. The answer is the applied snapshot, and
                # the entries the runtime refused - each retired - are named
                # in `warnings`. A failure here would make every deploy /
                # undeploy of ANOTHER strategy read "unconfirmed" although the
                # runtime applied it. It is known by the lines it carries, so
                # that this endpoint names nothing outside `self.strategy`;
                # every other ValueError is a file refused WHOLE: a failure.
                warnings = getattr(ex, 'refused_entry_warnings', None)
                if warnings is None:
                    raise
            finally:
                # What was applied is subscribed whatever the load answered.
                await self.strategy._reconcile()
            result = SuccessFail.success(
                [StrategyConfig.from_strategy(s) for s in self.strategy.get_strategies()]
            )
            result.warnings = list(warnings)
            try:
                result.warnings += self.strategy.not_loaded_warnings()
            except Exception:
                pass        # a report beside the answer: the file was applied, and the service's log names them
            return result
        except Exception as ex:
            return SuccessFail.fail(error=str(ex) or type(ex).__name__, exception=ex)
