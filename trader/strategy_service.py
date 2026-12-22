from asyncio import AbstractEventLoop, TimerHandle
from trader.common.logging_helper import (
    finish_log_writes, log_writes_in_a_thread, LogLevels, prune_old_logs, set_all_log_level, setup_logging,
)
from trader.common.loop_health import configure_event_loop
from trader.container import Container, default_config_path, say_policy_files
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.supervision_policy import EXIT, restart_decision, WAIT
from typing import Optional

import asyncio
import click
import os
import signal


logging = setup_logging(module_name='strategy_service')

MAX_RUNTIME_RESTARTS = 5
RESTART_DELAY_BASE = 5
RESTART_DELAY_CAP = 60


@click.command()
@click.option('--simulation', required=False, default=False, help='load with historical data')
@click.option('--config', required=False, default='',
              help='trader.yaml config file location')
@click.option('--debug', is_flag=True, default=False,
              help='enable asyncio debug mode (same as MMR_ASYNCIO_DEBUG=1)')
@log_writes_in_a_thread()
def main(simulation: bool,
         config: str,
         debug: bool = False):

    if not config:
        config = default_config_path()

    # Session log retention (MMR_LOG_RETENTION_DAYS, default 14; 0 = off).
    prune_old_logs(logger=logging)

    is_stopping = False
    # The restart that is waiting for its delay, if there is one: armed by
    # on_runtime_done after a crash, cleared when it comes due.
    restart_timer: Optional[TimerHandle] = None
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def stop_loop(loop: AbstractEventLoop):
        nonlocal is_stopping, restart_timer
        if loop.is_running() and not is_stopping:
            is_stopping = True
            if restart_timer is not None:
                # A restart waiting for its delay is a TIMER of the loop, not a
                # task: the cancellations below do not reach it, and the loop
                # is kept running for up to 30 s. Left armed it came due during
                # the stop and built a runtime generation that nothing stopped.
                restart_timer.cancel()
                restart_timer = None
                logging.info('strategy_runtime restart dropped: the service is stopping')
            pending_tasks = [
                task for task in asyncio.all_tasks(loop) if not task.done()
            ]
            for task in pending_tasks:
                task.cancel()
            async def finish_shutdown():
                # Keep the loop alive to run runtime.finally, reap strategy
                # children, and release sockets before the process exits.
                if pending_tasks:
                    await asyncio.wait(pending_tasks, timeout=30)
                loop.stop()
            loop.create_task(finish_shutdown())

    if simulation:
        raise ValueError('simulation not implemented yet')

    try:
        # TRADER_NODEBUG is a LOG-LEVEL switch only (historical name). asyncio
        # debug mode is opt-in via --debug / MMR_ASYNCIO_DEBUG and is no
        # longer implied by its absence — see trader/common/loop_health.py.
        if os.environ.get('TRADER_NODEBUG'):
            set_all_log_level(LogLevels.CRITICAL)
        configure_event_loop(loop, logging, cli_debug=debug)

        loop.add_signal_handler(signal.SIGINT, stop_loop, loop)
        loop.add_signal_handler(signal.SIGTERM, stop_loop, loop)

        container = Container.create(config)
        # Which policy files this process has in force, in full - and a WARNING
        # when they are not in one directory (a service started with --config).
        # The paths at DEBUG here (this service's own log file holds DEBUG; the
        # other two services say them at INFO): a landed test of this
        # service's restart lines reads every INFO line that holds the word
        # 'restart', and a path can hold any word.
        say_policy_files('strategy_service', getattr(container, 'config_file', ''), logging, level=LogLevels.DEBUG)
        restart_count = 0

        def on_runtime_done(task: asyncio.Task):
            nonlocal restart_count, is_stopping, restart_timer
            # What follows this ending is decided by the pure, contracted
            # supervision_policy.restart_decision. The task's exception is
            # asked for only where it was before: not while stopping (it is
            # then left unretrieved) and not from a cancelled task (asking
            # raises).
            cancelled = task.cancelled()
            ex = None if is_stopping or cancelled else task.exception()
            decision = restart_decision(
                stopping=is_stopping, cancelled=cancelled, crashed=ex is not None,
                restart_count=restart_count, max_restarts=MAX_RUNTIME_RESTARTS,
                delay_base=RESTART_DELAY_BASE, delay_cap=RESTART_DELAY_CAP)
            if decision.action == WAIT:
                if not is_stopping:
                    # The runtime is gone and nothing brings it back: WAIT builds
                    # no generation and the process stays up, so the launcher
                    # (which restarts a process that EXITS) sees nothing. This
                    # line is the only word there is about that state; it was
                    # INFO 'task completed normally', which reads as healthy.
                    # What the service does next is unchanged. After a requested
                    # stop nothing is said at all.
                    logging.error(
                        'strategy_runtime ended without an error ({}) and no stop of the service was '
                        'requested: this process now runs NO strategies - no signals, no strategy '
                        'exits, no time exits; broker-side stops remain - and nothing rebuilds the '
                        'runtime. Restart strategy_service.'.format(
                            'its task was cancelled, and not by a stop of the service' if cancelled
                            else 'its task returned'))
                return

            restart_count = decision.restart_count
            logging.error('strategy_runtime crashed (attempt {}/{}): {}'.format(
                restart_count, MAX_RUNTIME_RESTARTS, ex))

            if decision.action == EXIT:
                logging.error('strategy_runtime exceeded max restarts ({}), stopping service'.format(
                    MAX_RUNTIME_RESTARTS))
                loop.call_soon(stop_loop, loop)
                return

            delay = decision.delay
            logging.info('restarting strategy_runtime in {}s'.format(delay))
            restart_timer = loop.call_later(delay, _start_runtime)

        def _start_runtime():
            nonlocal restart_timer
            restart_timer = None
            if is_stopping:
                # Once a stop was asked for nothing is built
                # (supervision_policy.restart_decision's rule, held here for
                # the restart it had already granted): a generation created
                # now is in no list the stop cancelled, so its own shutdown
                # would never run before the process is gone.
                logging.info('strategy_runtime restart dropped: the service is stopping')
                return
            async def run_generation():
                # A stopped executor/thread pool/socket set is not reusable.
                # Each supervised restart owns a fresh runtime generation.
                strategy_runtime = container.resolve(StrategyRuntime)
                await asyncio.to_thread(strategy_runtime.connect)
                await strategy_runtime.run()
            task = loop.create_task(run_generation())
            task.add_done_callback(on_runtime_done)

        _start_runtime()
        loop.run_forever()
    except KeyboardInterrupt:
        logging.debug('KeyboardInterrupt')
        stop_loop(loop)
        exit()
    except SystemExit:
        logging.debug('SystemExit')
        finish_log_writes()
        os._exit(0)


if __name__ == '__main__':
    main()
