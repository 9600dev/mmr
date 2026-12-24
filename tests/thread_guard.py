"""Ends a test process that has started far more threads than any test needs.

On 2026-12-23 every StrategyRuntime started a thread that nothing ended. One test makes 1,260 of
them, and another process of the same run had as many; the load rose above 800 and the kernel of the
machine gave up, with a live trading stack on it. No test had failed. Most tests leave ten threads
behind or fewer; the most seen at once in one process, beside that one, was some thirty.
"""

import collections
import os
import threading
from time import sleep              # the real one: tests put their own in the module, and count its calls

LIMIT = 500
STATUS = 70


def report(limit: int = LIMIT) -> str:
    """What to say when there are more than ``limit`` threads, and '' while there are not."""
    if threading.active_count() <= limit:
        return ''
    named = collections.Counter(thread.name.rstrip('0123456789-_') or thread.name for thread in threading.enumerate())
    what = ', '.join(f'{count} x {name}' for name, count in named.most_common(4))
    return (f'\n\nTHREADS: this process has {threading.active_count()} of them ({what}), the limit of the suite is {limit}. '
            f'It is ended here, before it takes the machine with it. The test that runs: '
            f'{os.environ.get("PYTEST_CURRENT_TEST", "none")}\n')


def install(limit: int = LIMIT) -> None:
    out = os.dup(2)                     # pytest puts a file in the place of 2 while a test runs

    def watch() -> None:
        while True:
            said = report(limit)
            if said:
                os.write(out, said.encode())
                os._exit(STATUS)
            sleep(0.2)

    threading.Thread(target=watch, name='thread-guard', daemon=True).start()
