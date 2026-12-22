#!/usr/bin/env python3
"""Time fresh MMR CLI processes. Only timings and failure categories leave this script."""

import argparse
import json
import math
import statistics
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor


COMMANDS = ('session', 'data summary', 'u list', 'strategies', 'orders', 'status',
            'positions', 'portfolio-risk', 'market-hours')


def measure(command):
    start = time.perf_counter()
    try:
        result = subprocess.run(['mmr', '--json', *command.split()], capture_output=True,
                                stdin=subprocess.DEVNULL, timeout=50)
        ms = round((time.perf_counter() - start) * 1000)
        if result.returncode:
            return f'exit {result.returncode}'
        reply = json.loads(result.stdout)
        if not isinstance(reply, dict) or 'data' not in reply or reply.get('error') or reply.get('success') is False:
            return 'invalid response'
        data = reply['data']
        if command == 'session' and (not isinstance(data, dict) or not isinstance(data.get('portfolio'), dict)
                                     or data['portfolio'].get('rpc_errors') != []):
            return 'incomplete session'
        if command == 'status' and (not isinstance(data, dict) or data.get('ib_answering') is not True
                                    or data.get('pending_proposals') is None):
            return 'incomplete status'
        return ms
    except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
        return type(exc).__name__


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rounds', type=int, default=3, help='Concurrent rounds after one serial pass')
    parser.add_argument('--include-proposals', action='store_true',
                        help='Also list proposals. This command can expire stale pending proposals.')
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error('At least one concurrent round is required')
    commands = list(COMMANDS)
    if args.include_proposals:
        commands.insert(4, 'proposals --limit 2')
    serial = {cmd: measure(cmd) for cmd in commands}
    print(json.dumps({'serial_ms': serial}), flush=True)
    rounds = []
    with ThreadPoolExecutor(max_workers=len(commands)) as workers:
        for _ in range(args.rounds):
            times = dict(zip(commands, workers.map(measure, commands)))
            rounds.append(times)
            print(json.dumps({'concurrent_ms': times}), flush=True)
    summary = {}
    for cmd in commands:
        values = sorted(r[cmd] for r in rounds if isinstance(r[cmd], int))
        row = {'errors': len(rounds) - len(values)}
        if values:
            row.update(median_ms=statistics.median(values), max_ms=max(values))
        if len(values) >= 20:
            row['p95_ms'] = values[math.ceil(.95 * len(values)) - 1]
        summary[cmd] = row
    print(json.dumps({'concurrent_summary': summary}))
    return int(any(not isinstance(ms, int) for row in [serial, *rounds] for ms in row.values()))


if __name__ == '__main__':
    raise SystemExit(main())
