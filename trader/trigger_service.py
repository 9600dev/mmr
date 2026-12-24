"""Entry point of the trigger service (``trader/triggers/service.py``)."""

import argparse
import asyncio
import signal

from trader.common.loop_health import configure_event_loop
from trader.common.logging_helper import log_writes_in_a_thread, prune_old_logs, setup_logging
from trader.container import Container, default_config_path

logging = setup_logging(module_name='trigger_service')


@log_writes_in_a_thread()
def main():
    parser = argparse.ArgumentParser(prog='trigger-service', description='MMR trigger service')
    parser.add_argument('--config', default='', help='trader.yaml config file location')
    args = parser.parse_args()
    prune_old_logs(logger=logging)
    from trader.triggers.service import TriggerService
    service = Container.create(args.config or default_config_path()).resolve(TriggerService)

    async def run():
        monitor = configure_event_loop(asyncio.get_running_loop(), logging)          # says it when something held the loop: a `triggers list` took 4.4 s once
        task = asyncio.ensure_future(service.run())
        for number in (signal.SIGINT, signal.SIGTERM):
            asyncio.get_running_loop().add_signal_handler(number, task.cancel)
        try:
            await task
        except asyncio.CancelledError:
            logging.info('trigger_service stopped')
        finally:
            monitor.stop()

    asyncio.run(run())


if __name__ == '__main__':
    main()
