"""A process of its own for tests/test_close_all_closed_output_real_process.py:
`mmr [--json] close-all-positions --yes` through the real ``main()`` with file
descriptor 1 a pipe whose reader is closed while the cancel-all is carried out -
and then NOTHING: the interpreter is left to end by itself, as the command's
process does. (Fix unit D78.)

What only a real process shows: text that a ``print`` left in standard output's
buffer is written when the interpreter ends, and a write that fails THERE makes
the exit status 120 with ``BrokenPipeError`` on standard error - after
``main()`` has said 1.

    python close_all_closed_output_child.py <result file> <scenario> [--json]

``scenario``: ``one close refused`` | ``the cancel-all raised`` |
``somebody reads`` (the control: the reader stays, nothing is refused).
The requests that were made are written to the result file as JSON before the
process ends. Nothing of the stack can be reached: the SDK's only client is the
harness's recording one, and the process is sealed against starting another.
"""
from __future__ import annotations

import contextlib
import json
import os
import sys
from unittest import mock


def run() -> None:
    result_file, scenario, *flags = sys.argv[1:]
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import agent_surface_harness as harness
    import trader.mmr_cli as cli
    from agent_surface_harness import AccountRpc, Holding, Resting, sdk_over

    book = [
        Holding('F', 9599491, 100.0, price=11.2, daily_pnl=14.0),
        Holding('BHP', 4036812, -34.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6, daily_pnl=-3.0),
        Holding('GOOGL', 208813719, 7.5, price=171.3, daily_pnl=2.0),
    ]
    stops = [Resting(501, 9599491, 'F', 'SELL'), Resting(502, 4036812, 'BHP', 'BUY', quantity=34.0)]
    rpc = AccountRpc(book, working=stops, refuses={4036812} if scenario == 'one close refused' else set())

    # File descriptor 1 becomes a pipe of this process's own. `sys.stdout` was made
    # over a descriptor that was no terminal, so it is block-buffered - as it is
    # for a command whose output a helper or a `| head` reads.
    read_fd, write_fd = os.pipe()
    os.dup2(write_fd, 1)
    os.close(write_fd)
    answer = rpc.answers['cancel_all']

    def cancel_all():
        if scenario != 'somebody reads':
            os.close(read_fd)                    # the reader goes, while the cancel-all is carried out
        if scenario == 'the cancel-all raised':
            raise TimeoutError('RPC cancel_all timed out after 30s')
        return answer()
    rpc.answers['cancel_all'] = cancel_all

    def say_what_was_asked() -> None:
        with open(result_file, 'w') as out:
            json.dump({'names': rpc.names,
                       'orders': [[order.symbol, order.action, order.quantity] for order in rpc.orders]}, out)

    with contextlib.ExitStack() as stack:
        stack.enter_context(harness.sealed())
        stack.enter_context(mock.patch.object(cli, '_maybe_proxy_to_container', harness._stays_in_this_process))
        stack.enter_context(harness._a_configuration_of_its_own())
        stack.enter_context(mock.patch.object(sys, 'argv', ['mmr', *flags, 'close-all-positions', '--yes']))
        stack.enter_context(mock.patch.object(cli, 'MMR', harness._SdkFactory(sdk_over(rpc))))
        stack.callback(say_what_was_asked)
        cli.main()                               # ends as the command does: by returning, or by SystemExit


if __name__ == '__main__':
    run()
