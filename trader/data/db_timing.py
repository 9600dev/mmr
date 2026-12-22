"""Opt-in DuckDB phase timings. Never emit SQL, its parameters, or database paths."""
import json
import os
import sys
from contextlib import nullcontext
from time import perf_counter_ns


def transaction_timer():
    """A JSON line on stderr for each attempt at a transaction, including failures."""
    if os.environ.get('MMR_DB_TIMINGS') != '1':
        return nullcontext()
    caller = sys._getframe(2)
    while caller.f_code.co_qualname in (
        'DuckDBConnection.execute', 'DuckDBConnection.read_report', 'DuckDBConnection.read_optional_report'
    ) and caller.f_back is not None:
        caller = caller.f_back
    return _TransactionTimer(caller.f_code.co_qualname)


class _TransactionTimer:
    def __init__(self, operation: str):
        self.operation = operation
        self.retries = 0
        self.phases: dict[str, int] = {}
        self.phase = 'lock'
        self.mark = self.start = perf_counter_ns()

    def __enter__(self):
        return self

    def begin(self, phase: str) -> None:
        now = perf_counter_ns()
        self.phases[self.phase] = self.phases.get(self.phase, 0) + now - self.mark
        self.mark = now
        self.phase = phase

    def __exit__(self, exc_type, exc, tb):
        # This runs after releasing the file lock. Diagnostics must never
        # turn a committed write into a reported failure or hide an error.
        try:
            self.begin('done')
            payload = dict(operation=self.operation, retries=self.retries, ok=exc_type is None,
                           total_ms=round((self.mark - self.start) / 1e6, 3))
            payload.update({key + '_ms': round(value / 1e6, 3) for key, value in self.phases.items()})
            print('MMR_DB_TIMING ' + json.dumps(payload, separators=(',', ':')), file=sys.stderr)
        except Exception:
            pass
