"""The two decisions inside the DuckDB lock retry, as pure functions.

`DuckDBConnection.execute_atomic` opens a short-lived connection for every
store call in both trading services. DuckDB locks the file across processes,
so the open fails while another process has it (the nightly backup, a sweep
child, an `mmr` command, the other service), and the loop there has to decide
two things each time:

  * is this failure another process holding the file, or something permanent
    (a file that is not a database, a missing directory, no permission)? Only
    the first is worth waiting for: `is_lock_contention`;
  * how long to wait before each further attempt, and how many attempts there
    are at all: `backoff_delays`.

Both were inline in the loop, where no test reached them deterministically:
its retry arm ran only inside the subprocesses of one unrelated test and its
exhausted arm in none (verification gap G109). They are here so that they can
carry contracts, be checked symbolically and be mutation-tested; the loop
keeps the parts that are not decisions - the open, the sleep, the jitter draw
and the per-file lock.

Nothing in this module does I/O, sleeps, or reads a clock.
"""
from __future__ import annotations

import math

import deal

#: More attempts than this is a caller's mistake, not a retry policy.
MAX_ATTEMPTS = 1024


@deal.safe
@deal.pre(lambda message: isinstance(message, str), message='the error text must be a str')
@deal.ensure(lambda message, result: result or 'lock' not in message.lower())
@deal.ensure(lambda message, result: result or 'conflict' not in message.lower())
@deal.ensure(lambda message, result: not result or 'lock' in message.lower() or 'conflict' in message.lower())
def is_lock_contention(message: str) -> bool:
    """Does the text of an open failure say that another process holds the file?

    True when it mentions a lock or a conflict, in any case; False for
    everything else, which the caller raises at once. DuckDB 2.0.1 words a held
    file as 'Could not set lock on file "...": Conflicting lock is held in ...
    (PID n)'. The TEXT is the only signal there is - the exception class is the
    same IOException a corrupt or unreadable file raises - so the argument is
    the text, and the caller passes only an IOException's: any other exception
    class is never retried, whatever it says.

    The whole text is searched, and DuckDB puts the file's PATH in it. A text
    about a file whose path contains one of the words is therefore read as
    contention whatever went wrong. That is what this function does, stated
    here rather than hidden; tests/invariants/test_lock_retry.py pins it as a
    defect. The store does not hand it such a text: `execute_atomic` takes its
    own database path out of the error before it asks (BUG-127 - a corrupt
    database under `/srv/blocker/` used to be re-opened for the whole budget).
    A caller that passes a text with a path in it gets the answer above.
    """
    lowered = message.lower()
    return 'lock' in lowered or 'conflict' in lowered


def _is_duration(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _is_attempt_count(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= MAX_ATTEMPTS


@deal.safe
@deal.pre(lambda attempts, base, cap: _is_attempt_count(attempts),
          message='attempts must be an int between 0 and MAX_ATTEMPTS')
@deal.pre(lambda attempts, base, cap: _is_duration(base) and _is_duration(cap) and 0 < base <= cap,
          message='base and cap must be finite durations with 0 < base <= cap')
@deal.ensure(lambda attempts, base, cap, result: len(result) == attempts)
@deal.ensure(lambda attempts, base, cap, result: all(base <= delay <= cap for delay in result))
@deal.ensure(lambda attempts, base, cap, result: not result or result[0] == base)
@deal.ensure(lambda attempts, base, cap, result: all(
    later == min(earlier * 2, cap) for earlier, later in zip(result, result[1:])))
def backoff_delays(attempts: int, base: float, cap: float) -> tuple[float, ...]:
    """The wait that follows each failed attempt, before any jitter is added.

    One entry per attempt: the first is ``base``, each next one twice the one
    before, and none exceeds ``cap``. The caller adds a random 0-100% to each,
    so the time a call can spend waiting lies between ``sum(result)`` and twice
    that. For the store's own schedule - 32 attempts, 50 ms, 2 s - that is
    55.15 s to 110.3 s.

    The length is the number of ATTEMPTS, not of gaps between them: the loop
    also waits after its last failed attempt (pinned as today's behaviour in
    tests/test_duckdb_retry_deterministic.py).
    """
    delays = []
    delay = base
    for _ in range(attempts):
        delays.append(delay)
        delay = min(delay * 2, cap)
    return tuple(delays)
