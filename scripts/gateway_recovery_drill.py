#!/usr/bin/env python3
"""A stand-in for trader_service in the PAPER drill of the gateway recovery.

The gateway's watchdog restarts the gateway container when trader_service
states, in the directory both share, that the gateway has been logged out of
IBKR with its API port up (docs/MONITORING.md, "Gateway recovery"). That state
cannot be produced on demand. This writes the statement trader_service would
write - advancing "lost" lines, through the same code - so that the REAL
watchdog, in the real gateway container, under the real run.sh, counts three
checks and restarts the gateway: the restart path end to end, and its bound.

    docker exec -d -u trader -w /home/trader/mmr mmr-mmr-1 python3 scripts/gateway_recovery_drill.py \\
        --dir /home/trader/.local/share/mmr/tws_settings/.mmr-recovery --restart-the-paper-gateway

Run it INSIDE the mmr container, where trader_service writes from. Run on a
macOS host it writes the same file, but the gateway container cannot read it:
after each replacement on the host the container's entry still points at the
old file (Docker Desktop file sharing), so the watchdog reads "unreadable or
invalid" at most checks and never counts three in a row (paper gateway,
2026-12-12; from the mmr container the same file was read 240 times of 240).

Run it with trader_service's own statement switched off (GATEWAY_LOST_AFTER_S=0),
or the two writers alternate and the watchdog sees two processes and never
counts to three. Stop it with Ctrl-C (in the container: SIGINT to the process).

What it can and cannot do:
  * it can only ever restart a PAPER gateway: the statement's mode is
    hard-coded ``paper``, and a live gateway's watchdog refuses a statement
    for another mode. It also refuses to start when the watchdog reading the
    directory says it runs on anything but a paper gateway;
  * it refuses a real recovery directory (one holding ``last_restart`` or
    ``watchdog_state``) without ``--restart-the-paper-gateway``;
  * it never creates the directory and never deletes anything. The last line
    it wrote goes stale after two minutes and is then ignored;
  * it can do nothing `docker restart` of the gateway container cannot.
"""
import argparse
import os
import sys
import tempfile
import time
import uuid
from pathlib import Path


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--dir', required=True, help='the recovery directory (.../tws_settings/.mmr-recovery)')
    parser.add_argument('--held', type=int, default=700, help='seconds the stand-in claims at its first statement')
    parser.add_argument('--need', type=int, default=600, help='the threshold written into the statement (60..86400)')
    parser.add_argument('--interval', type=float, default=5.0, help='seconds between statements (trader_service: 30)')
    parser.add_argument('--seconds', type=float, default=3600.0, help='stop by itself after this long')
    parser.add_argument('--restart-the-paper-gateway', action='store_true',
                        help='required when DIR is a real recovery directory (it holds last_restart or watchdog_state)')
    args = parser.parse_args(argv)

    # Before any `trader` import: never write into the live log directory.
    os.environ.setdefault('MMR_LOG_DIR', tempfile.mkdtemp(prefix='mmr-drill-logs-'))
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from trader.trading import gateway_marker, gateway_recovery

    directory = os.path.expanduser(args.dir)
    if not os.path.isdir(directory):
        print(f'{directory} does not exist (the gateway watchdog creates it): nothing written', file=sys.stderr)
        return 2
    real = any(os.path.lexists(os.path.join(directory, name)) for name in ('last_restart', 'watchdog_state'))
    if real and not args.restart_the_paper_gateway:
        print(f'{directory} is a real recovery directory: a gateway watchdog reading it will RESTART THE PAPER '
              'GATEWAY. Pass --restart-the-paper-gateway to go on.', file=sys.stderr)
        return 2
    watchdog = None
    state_file = os.path.join(directory, gateway_marker.WATCHDOG_FILE)
    if os.path.isfile(state_file):                              # only ever a regular file
        try:
            with open(state_file, encoding='ascii', errors='replace') as handle:
                text = handle.read(512)
        except OSError as ex:
            print(f'cannot read {state_file} ({ex}): refusing', file=sys.stderr)
            return 2
        watchdog = gateway_marker.parse_watchdog_state(text)
        if watchdog is None:
            print(f'{state_file} is not a watchdog state line: cannot tell which gateway reads this directory; '
                  'refusing', file=sys.stderr)
            return 2
    elif os.path.lexists(state_file):
        print(f'{state_file} is not a regular file: refusing', file=sys.stderr)
        return 2
    if watchdog is not None and watchdog.gateway != 'paper':
        print(f'the watchdog reading {directory} runs on a {watchdog.gateway} gateway: refusing', file=sys.stderr)
        return 2
    if not gateway_recovery.NEED_MIN_S <= args.need <= gateway_recovery.NEED_MAX_S or args.held < 0 \
            or args.interval <= 0:
        print('--need must be 60..86400, --held >= 0 and --interval > 0', file=sys.stderr)
        return 2

    if sys.platform != 'linux':
        print('WARNING: this is not a Linux host. Through Docker Desktop the gateway container cannot reliably read '
              'a statement that is replaced here, and its watchdog will not count three checks in a row. Run the '
              'drill inside the mmr container (see the top of this file).', file=sys.stderr)
    writer = gateway_marker.MarkerWriter(directory)
    boot, started, seq = uuid.uuid4().hex, time.monotonic(), 0
    print(f'stand-in boot {boot[:8]}: writing "lost" statements for a PAPER gateway into {directory} every '
          f'{args.interval:g}s (Ctrl-C stops)', flush=True)
    try:
        while time.monotonic() - started < args.seconds:
            seq += 1
            held = float(args.held) + (time.monotonic() - started)
            statement = gateway_recovery.statement_of(
                gateway_recovery.Assessment(gateway_recovery.LOST, held, gateway_recovery.WHY_1100),
                'paper', boot, 1, seq, int(time.time()), args.need)
            result = writer.write(gateway_recovery.render(statement))
            if result['error']:
                print(f'not written: {result["error"]}', file=sys.stderr)
                return 1
            seen = gateway_marker.parse_watchdog_state(result.get('watchdog'))
            print(f'seq {seq} held {statement.held}s  watchdog: '
                  + (f'{seen.policy}/{seen.reason} checks={seen.checks} verdict={seen.verdict}' if seen
                     else 'no state file'), flush=True)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    print('stopped; the last statement goes stale in two minutes')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
