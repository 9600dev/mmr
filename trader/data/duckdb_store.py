import datetime as dt
import dill
import duckdb
import os
import pandas as pd
import sys
import threading

from contextlib import contextmanager
from pathlib import Path
from typing import Any, Optional

from trader.common.logging_helper import setup_logging
from trader.data.db_timing import transaction_timer
from trader.data.lock_retry import backoff_delays, is_lock_contention
from trader.data.store import DataStore, ObjectStore
# No cycle: clientserver imports trader.common only, and resolves the trader
# classes it allocates by name, at load time.
from trader.messaging.clientserver import DillDeserializationError, restricted_loads

logging = setup_logging(module_name='duckdb_store')


# Marker file written by `docker.sh up()` into the HOST data directory. Inside
# the container that same directory IS the mmr_db_data named volume, so the
# marker is invisible there — which is precisely the discriminator we need:
# present  => this path is the host-side shadow, the live DB is in the container
# absent   => normal (in-container, or a non-Docker install where host IS live)
SHADOWED_DB_MARKER = '.db_in_container_volume'


class ShadowedDatabaseError(RuntimeError):
    """Opening a DuckDB that a container volume shadows.

    `trader.yaml` gives one path (`~/.local/share/mmr/data/mmr.duckdb`) which
    resolves to DIFFERENT files on the host and in the container, because
    docker-compose overlays `data/` with the mmr_db_data volume. Host-side reads
    therefore hit a near-empty stub and DuckDB happily creates it on open, so
    `mmr backtests` returned `{"data": []}` and `mmr status` reported a
    pending_proposals count from the wrong database — silent wrong answers,
    which this codebase treats as worse than no answer.
    """


_shadow_warned: set[str] = set()


def _assert_not_shadowed(db_path: str) -> None:
    marker = os.path.join(os.path.dirname(os.path.abspath(db_path)), SHADOWED_DB_MARKER)
    if not os.path.exists(marker):
        return
    if os.environ.get('MMR_ALLOW_HOST_DB') == '1':
        # Deliberate host-side use (e.g. backtesting against separately
        # downloaded data). Still say so once — loudly, on stderr, so it can't
        # be mistaken for the live DB.
        if db_path not in _shadow_warned:
            _shadow_warned.add(db_path)
            print(
                f'WARNING: MMR_ALLOW_HOST_DB=1 — using host-side {db_path}, which is '
                'NOT the live database the services read.',
                file=sys.stderr,
            )
        return
    raise ShadowedDatabaseError(
        f'{db_path} is not the live database.\n'
        f'This directory is shadowed by the Docker volume mmr_db_data, so the DuckDB '
        f'the services actually read lives INSIDE the container. Reading it here '
        f'returns empty results rather than an error, which is why this refuses.\n'
        f'  interactive:  ./docker.sh -e   then run mmr in the container\n'
        f'  one-shot:     docker exec -u trader -w /home/trader/mmr mmr-mmr-1 mmr <command>\n'
        f'  host DB anyway (separate data, not the live book): MMR_ALLOW_HOST_DB=1'
    )


class DatabaseBusyError(RuntimeError):
    """A bounded transaction could not acquire a lock in time.

    For an external file lock the cause is DuckDB's error naming the holder.
    Other open failures propagate immediately.
    """


class DuckDBConnection:
    """Manager for DuckDB database connections.

    DuckDB only allows one write connection per database file across all
    processes.  To support multiple services (trader_service, strategy_service)
    accessing the same database, we use short-lived connections: connect,
    execute, close. Connection and transaction overhead is paid on every call;
    batch related work in execute_atomic and keep contention off broker/event
    loop threads.
    """

    _instances: dict[str, 'DuckDBConnection'] = {}
    _class_lock = threading.Lock()

    def __init__(self, db_path: str):
        # Refuse the host-side shadow BEFORE creating directories or letting
        # DuckDB create a stub file on open — the earliest point at which a
        # wrong-database read can still be turned into a loud failure.
        _assert_not_shadowed(db_path)
        self.db_path = os.path.realpath(os.path.expanduser(db_path))
        self._lock = threading.Lock()
        # Ensure directory exists
        db_dir = os.path.dirname(self.db_path)
        if db_dir:
            Path(db_dir).mkdir(parents=True, exist_ok=True)

    @classmethod
    def get_instance(cls, db_path: str) -> 'DuckDBConnection':
        db_path = os.path.realpath(os.path.expanduser(db_path))
        with cls._class_lock:
            if db_path not in cls._instances:
                cls._instances[db_path] = DuckDBConnection(db_path)
            return cls._instances[db_path]

    def execute(
        self,
        query: str,
        params: Optional[list] = None,
        fetch: str = 'none',
    ):
        """Execute a query atomically and return results (or None).

        fetch: 'none' returns None, 'all' returns list of tuples,
        'one' returns a single tuple (or None), 'df' returns a DataFrame.

        The connection is opened and closed inside the lock, so callers
        never hold a connection reference beyond this call. For multi-
        statement atomicity (register + insert + unregister), use
        execute_atomic().
        """
        def _run(conn):
            result = conn.execute(query, params) if params else conn.execute(query)
            if fetch == 'all':
                return result.fetchall()
            if fetch == 'one':
                return result.fetchone()
            if fetch == 'df':
                return result.fetchdf()
            return None

        return self.execute_atomic(_run)

    @contextmanager
    def _report_lock(self, timeout: float):
        # Do not join a long queue of writers just to render a report.
        if not self._lock.acquire(timeout=timeout):
            raise DatabaseBusyError('database busy with another local transaction')
        try:
            yield
        finally:
            self._lock.release()

    def read_report(self, query: str, params=None, *, frame=False, max_wait_s: float = 3.0):
        """A bounded, read-only transaction for display queries on existing files.

        Reports in different CLI processes can share a read lock. Release it
        before formatting, deserializing or doing any work on a broker loop.
        A timeout is an unavailable report, never evidence of an empty book.
        """
        def fetch(conn):
            result = conn.execute(query, params) if params else conn.execute(query)
            return result.fetchdf() if frame else result.fetchall()
        return self.execute_atomic(fetch, max_wait_s=max_wait_s, read_only=True)

    def read_optional_report(self, table: str, query: str, params=None, *, frame=False):
        """A report on a lazily created table is empty before the first write.

        Only use for tables where no prior data is normal. Keep lock errors,
        permission failures and malformed schemas visible to the caller.
        """
        _assert_not_shadowed(self.db_path)
        try:
            os.stat(self.db_path)
        except FileNotFoundError:
            return pd.DataFrame() if frame else []
        try:
            return self.read_report(query, params, frame=frame)
        except duckdb.CatalogException as exc:
            if f'Table with name {table} does not exist' not in str(exc):
                raise
            return pd.DataFrame() if frame else []

    def execute_atomic(self, fn, max_wait_s: Optional[float] = None, *, read_only: bool = False):
        """Execute a function with a short-lived connection.

        The function receives a DuckDBPyConnection and can perform
        multiple operations in one transaction. Success commits; any exception
        rolls the complete callback back. Callbacks must not manage transactions
        themselves. The connection is closed after the callback finishes.

        **Multi-process contention**: DuckDB uses file-level locking — a
        second process trying to open the same DB while another has a
        R/W connection will fail with an IOException. This matters when
        running parallel backtest subprocesses (the helper's
        ``backtest_batch(concurrency=N)``). We retry with exponential
        backoff + jitter so short-lived connections (open → write one
        row → close, typical at backtest end) don't all fail the first
        time they collide.

        ``max_wait_s`` bounds those retries, in seconds of real time counted
        from the call. ``None``, the default, is the behaviour above with
        nothing changed. With a bound the schedule is the same one, cut where
        the time runs out: the last wait is shortened to end at the bound, one
        more open is made there, and then ``DatabaseBusyError`` is raised with
        DuckDB's own error as its cause. It is for a caller that has something
        behind it which makes the write again and somebody waiting for its
        answer (the save of a strategy DISABLE: every reconcile pass writes it
        again). Writes wait for the local per-file lock as before and always
        get at least one open. A report bounds the local lock wait too.
        Neither mode bounds the transaction once the file is open. An
        open that fails for any reason other than a held file is raised at
        once, as without a bound.
        """
        import math
        import random
        import time as _time

        deadline = None
        if max_wait_s is not None:
            if isinstance(max_wait_s, bool) or not isinstance(max_wait_s, (int, float)) \
                    or not math.isfinite(max_wait_s) or max_wait_s < 0:
                raise ValueError(f'max_wait_s must be a finite number of seconds, zero or more: {max_wait_s!r}')
            deadline = _time.monotonic() + max_wait_s

        lock = self._report_lock(max_wait_s) if read_only and max_wait_s is not None else self._lock
        with transaction_timer() as timer, lock:
            last_err: Optional[Exception] = None
            # 32 attempts × growing-then-capped backoff gives 55–110s of
            # sleep before giving up (including jitter). Sized so 15+ concurrent backtest
            # subprocesses all land their final-row writes without a
            # single one getting starved out. The 8-attempt prior budget
            # (~6s) silently dropped most writes under sweeps with
            # concurrency >= 8 — see sweep b4v1od34x: 1080 "successful"
            # children, 0 actually persisted.
            # The schedule and the classification are the pure decisions of
            # this loop and live in lock_retry (contracted, symbolically
            # checked, mutation-tested); the open, the wait, the jitter draw
            # and the per-file lock stay here.
            for delay in backoff_delays(32, 0.05, 2.0):
                try:
                    if timer:
                        timer.begin('open')
                    if read_only:
                        conn = duckdb.connect(self.db_path, read_only=True)
                    else:
                        conn = duckdb.connect(self.db_path)
                    break
                except duckdb.IOException as ex:
                    # Only retry on lock contention — not on malformed
                    # files or permission errors. The error string is
                    # the most portable signal across DuckDB versions.
                    # DuckDB quotes the file's path in that string, and the
                    # path is not part of what went wrong: it is taken out
                    # before the text is read, so a database under
                    # `/srv/blocker/` that is corrupt is not waited for as if
                    # somebody held it. A held file is still recognised -
                    # 'Could not set lock on file "...": Conflicting lock is
                    # held in ...' says so outside the path.
                    if not is_lock_contention(str(ex).replace(self.db_path, '')):
                        raise
                    last_err = ex
                    wait = delay + random.uniform(0, delay)
                    if deadline is not None:
                        remaining = deadline - _time.monotonic()
                        if remaining <= 0:
                            raise DatabaseBusyError(
                                f'the database stayed busy for the {max_wait_s:g}s this '
                                f'{"report" if read_only else "write"} was given: '
                                f'{ex}') from ex
                        wait = min(wait, remaining)
                    if timer:
                        timer.retries += 1
                        timer.begin('backoff')
                    _time.sleep(wait)
            else:
                # Exhausted retries. Propagate so the caller (usually a
                # backtest subprocess) exits loudly rather than silently
                # dropping the write. The schedule has 32 entries, so an
                # attempt has failed and last_err is set; a type checker
                # cannot see that through the call (it could for range(32)).
                raise last_err  # type: ignore[misc]  # ty: ignore[invalid-raise]
            try:
                if timer:
                    timer.begin('begin')
                conn.execute('BEGIN TRANSACTION')
                if timer:
                    timer.begin('callback')
                result = fn(conn)
                if timer:
                    timer.begin('commit')
                conn.execute('COMMIT')
                return result
            except BaseException:
                if timer:
                    timer.begin('rollback')
                conn.execute('ROLLBACK')
                raise
            finally:
                if timer:
                    timer.begin('close')
                conn.close()


def _default_db_path() -> str:
    return os.path.join(os.path.expanduser('~'), '.mmr', 'data.duckdb')


def _say_default_db_path_used(store: str, given: object, default: str) -> None:
    """The one line a store logs when it opens the default file in place of its path.

    The stores built on a ``duckdb_path`` (the catalogue accessor, the tick and
    object stores) use it as given only when it ends in ``.duckdb`` or starts
    with ``/`` or ``~``; anything else - an empty path, ``data/mmr.db`` -
    selects ``_default_db_path()``. Until 2026-12-15 nothing said so: a service
    configured with such a path read an empty catalogue from the default file
    while its journals used the path as typed. This REPORTS the replacement and
    changes nothing about it (which file is opened is the caller's, before and
    after; whether such a path should be refused is an open owner decision).
    """
    logging.error(
        '%s was given the database path %r, which it does not use (a path is used as given '
        'only when it ends in .duckdb or starts with / or ~): it is using the default file '
        '%s in its place. Nothing is read from or written to the path it was given.',
        store, given, default)


class DuckDBDataStore(DataStore):
    """Time-series data storage backed by DuckDB.

    All tick data is stored in a single table ``tick_data``, unindexed (see
    ``_create_table``).  The ``date`` column is stored as TIMESTAMPTZ.
    """

    TABLE_NAME = 'tick_data'
    #: Indexes earlier versions created that a rebuild must not carry across.
    LEGACY_INDEXES = ('idx_tick_data_symbol_date',)
    #: Physical row order a rebuild writes. Reads are per (symbol, bar_size)
    #: over a date range, so this order lets row-group min/max pruning skip
    #: everything else: 2-3x faster than arrival order on the live data.
    COMPACT_ORDER = ('symbol', 'bar_size', 'date')

    def __init__(self, db_path: Optional[str] = None, *, report=False):
        self.db_path = db_path or _default_db_path()
        self._db = DuckDBConnection.get_instance(self.db_path)
        self._report = report
        if not self._report:
            self._ensure_table()

    def _ensure_table(self):
        self._db.execute_atomic(lambda conn: self._create_table(conn))

    QUARANTINE_TABLE = 'tick_data_quarantine'

    def _create_table(self, conn):
        # The quarantine holds bars a vendor sent us that cannot describe a
        # real market. They are KEPT, deliberately: dropping them destroys the
        # evidence that the source shipped them, and vendor quality over time
        # is worth measuring. Nothing reads this table for trading or
        # backtesting — that is the whole point of it being a separate table
        # rather than a flag column, which every reader would have to remember
        # to filter on.
        conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {self.QUARANTINE_TABLE} (
                symbol VARCHAR NOT NULL,
                date TIMESTAMPTZ NOT NULL,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE,
                volume DOUBLE,
                average DOUBLE,
                bar_count INTEGER,
                bar_size VARCHAR,
                what_to_show INTEGER,
                quarantined_at TIMESTAMPTZ NOT NULL,
                reason VARCHAR
            )
        """)
        conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {self.TABLE_NAME} (
                symbol VARCHAR NOT NULL,
                date TIMESTAMPTZ NOT NULL,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE,
                volume DOUBLE,
                average DOUBLE,
                bar_count INTEGER,
                bar_size VARCHAR,
                what_to_show INTEGER
            )
        """)
        # No index on (symbol, date) — deliberately. One was created here until
        # 2026-11-14 and it was all cost: no query this store runs used it
        # (identical plans and timings with index scans switched off; DuckDB
        # prunes these reads by row-group min/max), it was ~70% of the file
        # (3.7 GB of a 5.2 GB fresh copy), and DuckDB 1.x does not vacuum
        # deleted rows out of an indexed table, so every upsert's dead rows
        # stayed for good: 62 M live rows in 1,292 M stored, 28.6 GiB on disk.
        # An existing database keeps its index until `mmr data compact --apply`
        # rebuilds the file without it (LEGACY_INDEXES).

    # --------------------------------------------------------------------- #
    # DataStore interface
    # --------------------------------------------------------------------- #

    def read(
        self,
        symbol: str,
        start: Optional[dt.datetime] = None,
        end: Optional[dt.datetime] = None,
        bar_size: Optional[str] = None,
    ) -> pd.DataFrame:
        conditions = ["symbol = ?"]
        params: list[Any] = [symbol]

        if start is not None:
            conditions.append("date >= ?")
            params.append(start)
        if end is not None:
            conditions.append("date <= ?")
            params.append(end)
        if bar_size is not None:
            conditions.append("(bar_size = ? OR bar_size IS NULL)")
            params.append(bar_size)

        where = " AND ".join(conditions)
        query = f"""
            SELECT date, open, high, low, close, volume, average,
                   bar_count, bar_size, what_to_show
            FROM {self.TABLE_NAME}
            WHERE {where}
            ORDER BY date
        """

        def _read(conn):
            result = conn.execute(query, params)
            return result.fetchdf()

        df = self._db.execute_atomic(_read)

        if df.empty:
            return pd.DataFrame()

        # Convert the date column to a DatetimeIndex with UTC timezone
        df['date'] = pd.to_datetime(df['date'], utc=True)
        df = df.set_index('date')
        df.index.name = 'date'

        return df

    def read_many(
        self,
        symbols: list[str],
        start: Optional[dt.datetime] = None,
        end: Optional[dt.datetime] = None,
        bar_size: Optional[str] = None,
    ) -> dict[str, pd.DataFrame]:
        """Batched :meth:`read`: one connection and one query for many symbols.

        Every connection to a large history DB costs tens of milliseconds, so
        reading N symbols with N ``read()`` calls (the portfolio-risk
        correlation pass did this per position) is N connects + N scans.

        Returns ``{symbol: frame}`` where each frame has the same filter
        semantics, columns, ordering (by date) and UTC ``date`` index as
        ``read(symbol, start, end, bar_size)``. Symbols with no matching rows
        are ABSENT from the result (``read`` returns an empty frame for them).
        Non-NULL values are identical; only a column's dtype (and how a NULL
        is represented, NaN vs None) can differ, where it is all-NULL (or has
        NULLs) for one symbol but not for another in the same batch, because
        DuckDB types the whole result set at once.
        """
        unique = list(dict.fromkeys(symbols))
        if not unique:
            return {}
        conditions = [f"symbol IN ({', '.join('?' for _ in unique)})"]
        params: list[Any] = list(unique)
        if start is not None:
            conditions.append("date >= ?")
            params.append(start)
        if end is not None:
            conditions.append("date <= ?")
            params.append(end)
        if bar_size is not None:
            conditions.append("(bar_size = ? OR bar_size IS NULL)")
            params.append(bar_size)

        where = " AND ".join(conditions)
        query = f"""
            SELECT symbol, date, open, high, low, close, volume, average,
                   bar_count, bar_size, what_to_show
            FROM {self.TABLE_NAME}
            WHERE {where}
            ORDER BY symbol, date
        """

        def _read(conn):
            return conn.execute(query, params).fetchdf()

        df = (self._db.read_optional_report(self.TABLE_NAME, query, params, frame=True) if self._report
              else self._db.execute_atomic(_read))
        if df.empty:
            return {}

        df['date'] = pd.to_datetime(df['date'], utc=True)
        out: dict[str, pd.DataFrame] = {}
        for sym, group in df.groupby('symbol', sort=False):
            frame = group.drop(columns=['symbol']).set_index('date')
            frame.index.name = 'date'
            out[str(sym)] = frame
        return out


    def quarantine(self, symbol: str, df: pd.DataFrame, reason: str) -> int:
        """Persist rejected bars with the reason they were rejected.

        Append-only and never read by the trading or backtesting paths. Returns
        the number of rows recorded so the caller can log it.
        """
        if df is None or len(df) == 0:
            return 0
        frame = df.copy()
        frame['symbol'] = symbol
        frame['quarantined_at'] = pd.Timestamp.now(tz='UTC')
        frame['reason'] = reason
        if frame.index.name == 'date' or isinstance(frame.index, pd.DatetimeIndex):
            frame = frame.reset_index().rename(columns={'index': 'date'})
        cols = ['symbol', 'date', 'open', 'high', 'low', 'close', 'volume',
                'average', 'bar_count', 'bar_size', 'what_to_show',
                'quarantined_at', 'reason']
        for c in cols:
            if c not in frame.columns:
                frame[c] = None
        frame = frame[cols]

        def _run(conn):
            conn.register('quarantine_df', frame)
            conn.execute(
                f'INSERT INTO {self.QUARANTINE_TABLE} SELECT * FROM quarantine_df')
            conn.unregister('quarantine_df')
            return len(frame)

        return int(self._db.execute_atomic(_run))

    def write(self, symbol: str, df: pd.DataFrame) -> int:
        """Upsert by (symbol, date, bar_size); returns the number of rows stored."""
        if df.empty:
            return 0

        # Work with a copy so we don't mutate the caller's DataFrame
        write_df = df.copy()

        # Ensure we have a 'date' column (may come from index)
        if 'date' not in write_df.columns:
            if write_df.index.name == 'date' or isinstance(write_df.index, pd.DatetimeIndex):
                write_df = write_df.reset_index()
                if write_df.columns[0] != 'date':
                    write_df = write_df.rename(columns={write_df.columns[0]: 'date'})

        # Make sure dates are timezone-aware (UTC)
        write_df['date'] = pd.to_datetime(write_df['date'], utc=True)

        # Add symbol column
        write_df['symbol'] = symbol

        # Ensure all expected columns exist with defaults
        for col, default in [
            ('open', None), ('high', None), ('low', None), ('close', None),
            ('volume', None), ('average', None), ('bar_count', None),
            ('bar_size', None), ('what_to_show', None),
        ]:
            if col not in write_df.columns:
                write_df[col] = default

        # Select only the columns we care about in the right order
        cols = ['symbol', 'date', 'open', 'high', 'low', 'close', 'volume',
                'average', 'bar_count', 'bar_size', 'what_to_show']
        write_df = write_df[[c for c in cols if c in write_df.columns]]

        # A frame carrying two rows at the same instant (same bar_size) would
        # INSERT a same-instant duplicate the DELETE below cannot touch — both
        # rows are new, and the utc=True normalization above can collapse
        # timestamps that were distinct upstream (a tz-naive row beside a
        # tz-aware one survives every pandas index dedup, then lands on the
        # same instant here). Observed live as 14 GLD/XLK 1-min pairs: an
        # all-NULL placeholder beside a real bar at the same minute. Keep the
        # row that carries a close — a real bar beats a placeholder.
        dup_mask = write_df.duplicated(subset=['date', 'bar_size'], keep=False)
        if dup_mask.any():
            n_before = len(write_df)
            write_df = (
                write_df
                .assign(_has_close=write_df['close'].notna())
                .sort_values(['date', '_has_close'], kind='stable')
                .drop_duplicates(subset=['date', 'bar_size'], keep='last')
                .drop(columns='_has_close')
                .sort_values('date', kind='stable')
            )
            logging.warning(
                'dropped %d same-instant duplicate row(s) for %s before write '
                '(same date + bar_size twice in one frame; kept the row with '
                'a close where one side was a placeholder)',
                n_before - len(write_df), symbol)

        # Replace only the incoming keys. A range DELETE also removes bars
        # written by another downloader between this frame's observations.
        # A row without a close says "the source had nothing for this date" and
        # never takes the place of a bar that is stored for it.
        # execute_atomic owns the transaction, including registration/cleanup.
        def _write(conn):
            conn.register('__write_df', write_df)
            try:
                conn.execute(f"""
                    DELETE FROM {self.TABLE_NAME} AS stored USING __write_df AS incoming
                    WHERE stored.symbol = incoming.symbol
                      AND stored.date = incoming.date
                      AND stored.bar_size IS NOT DISTINCT FROM incoming.bar_size
                      AND (incoming.close IS NOT NULL OR stored.close IS NULL)
                """)
                return conn.execute(f"""
                    INSERT INTO {self.TABLE_NAME} SELECT * FROM __write_df AS incoming
                    WHERE incoming.close IS NOT NULL OR NOT EXISTS (
                        SELECT 1 FROM {self.TABLE_NAME} AS stored
                        WHERE stored.symbol = ? AND stored.close IS NOT NULL
                          AND stored.date = incoming.date
                          AND stored.bar_size IS NOT DISTINCT FROM incoming.bar_size)
                """, [symbol]).fetchone()[0]
            finally:
                conn.unregister('__write_df')

        stored = int(self._db.execute_atomic(_write))
        if stored < len(write_df):
            logging.info('kept %d stored bar(s) of %s that a no-data marker would have replaced',
                         len(write_df) - stored, symbol)
        return stored

    def delete(self, symbol: str) -> None:
        self._db.execute(
            f"DELETE FROM {self.TABLE_NAME} WHERE symbol = ?",
            [symbol],
        )

    def list_symbols(self) -> list[str]:
        def _list(conn):
            result = conn.execute(
                f"SELECT DISTINCT symbol FROM {self.TABLE_NAME} ORDER BY symbol"
            )
            return [row[0] for row in result.fetchall()]
        return self._db.execute_atomic(_list)

    def series_summary(self) -> pd.DataFrame:
        """Inventory of every stored (symbol, bar_size) series in ONE query.

        Columns: symbol, bar_size, start, end, rows, bars.

        * ``start``/``end`` span REAL bars only (``close IS NOT NULL``). The IB
          worker injects all-NULL placeholder rows for weekends and empty
          sessions; letting those set the extent made a series that stopped on
          Friday read as ending on Sunday. A series holding nothing but
          placeholders has NULL start/end, which is the honest answer.
        * ``rows`` counts every stored row, ``bars`` only the real ones, so
          ``rows - bars`` is the placeholder count.
        * Rows with a NULL ``bar_size`` are grouped under NULL and left to the
          caller to report; they are not silently folded into any bar size.

        The previous inventory issued min_date + max_date per symbol per bar
        size — each its own connection open/close — and took 5m25s over 1,144
        series. It was also wrong: neither call filtered on bar size, so every
        symbol appeared under every bar size with the extent of all of them.
        """
        query = f"""
            SELECT symbol,
                   bar_size,
                   MIN(date) FILTER (WHERE close IS NOT NULL) AS start,
                   MAX(date) FILTER (WHERE close IS NOT NULL) AS "end",
                   COUNT(*) AS rows,
                   COUNT(close) AS bars
            FROM {self.TABLE_NAME}
            GROUP BY symbol, bar_size
            ORDER BY bar_size, symbol
        """
        if self._report:
            from trader.data.series_inventory import series_inventory
            _assert_not_shadowed(self._db.db_path)
            df = series_inventory(self._db.db_path, lambda: self._db.read_optional_report(
                self.TABLE_NAME, query, frame=True))
        else:
            df = self._db.execute(query, fetch='df')
        if df is None or df.empty:
            return pd.DataFrame(columns=['symbol', 'bar_size', 'start', 'end', 'rows', 'bars'])
        for col in ('start', 'end'):
            df[col] = pd.to_datetime(df[col], utc=True)
        df['rows'] = df['rows'].astype('int64')
        df['bars'] = df['bars'].astype('int64')
        return df

    def last_bars(self, symbols: list[str], bar_size: str) -> dict[str, dt.datetime]:
        """Latest REAL bar (``close IS NOT NULL``) per symbol for one bar size.

        One query for the whole list. Symbols with no real bar are absent from
        the result — a placeholder row is not evidence that a series is
        current. Values are tz-aware UTC.
        """
        if not symbols:
            return {}
        placeholders = ','.join('?' * len(symbols))
        rows = self._db.execute(
            f"SELECT symbol, MAX(date) FROM {self.TABLE_NAME} "
            f"WHERE bar_size = ? AND close IS NOT NULL AND symbol IN ({placeholders}) "
            f"GROUP BY symbol",
            [bar_size, *symbols],
            fetch='all',
        ) or []
        result: dict[str, dt.datetime] = {}
        for symbol, last in rows:
            if last is None:
                continue
            if isinstance(last, dt.datetime):
                value = last
            else:
                value = pd.Timestamp(last).to_pydatetime()
                if not isinstance(value, dt.datetime):     # NaT
                    continue
            value = (value.replace(tzinfo=dt.timezone.utc) if value.tzinfo is None
                     else value.astimezone(dt.timezone.utc))
            result[str(symbol)] = value
        return result

    def min_date(self, symbol: str, bar_size: Optional[str] = None) -> dt.datetime:
        def _min(conn):
            if bar_size is not None:
                result = conn.execute(
                    f"SELECT MIN(date) FROM {self.TABLE_NAME} WHERE symbol = ? AND bar_size = ?",
                    [symbol, bar_size],
                )
            else:
                result = conn.execute(
                    f"SELECT MIN(date) FROM {self.TABLE_NAME} WHERE symbol = ?",
                    [symbol],
                )
            return result.fetchone()
        row = self._db.execute_atomic(_min)
        if row is None or row[0] is None:
            raise ValueError(f"No data found for symbol: {symbol}")
        val = row[0]
        if isinstance(val, dt.datetime):
            return val
        return pd.Timestamp(val).to_pydatetime()

    def max_date(self, symbol: str, bar_size: Optional[str] = None) -> dt.datetime:
        def _max(conn):
            if bar_size is not None:
                result = conn.execute(
                    f"SELECT MAX(date) FROM {self.TABLE_NAME} WHERE symbol = ? AND bar_size = ?",
                    [symbol, bar_size],
                )
            else:
                result = conn.execute(
                    f"SELECT MAX(date) FROM {self.TABLE_NAME} WHERE symbol = ?",
                    [symbol],
                )
            return result.fetchone()
        row = self._db.execute_atomic(_max)
        if row is None or row[0] is None:
            raise ValueError(f"No data found for symbol: {symbol}")
        val = row[0]
        if isinstance(val, dt.datetime):
            return val
        return pd.Timestamp(val).to_pydatetime()


# What `object_store` holds, as the (module, name) pairs a pickle of it names:
# universes — a `Universe` holding `SecurityDefinition`s, whose fields are
# str / int / float / bool — and plain values (`_portfolio_snapshot` is a dict
# of str and float; str, bytes, numbers, None, list, tuple, dict and set are
# built by pickle opcodes and name nothing). A blob that names anything else
# was not written by this store, and reading it is refused.
#
# The list only narrows the wire allowlist (`_DILL_GLOBALS` in
# trader/messaging/clientserver.py still decides what may be done with each
# name — both are allocate-only there, so `__init__` never runs on stored
# bytes). To store a new type: add it there if it is missing, add its pair
# here, and add an instance to tests/test_object_store_restricted_load.py.
OBJECT_STORE_GLOBALS = frozenset({
    ('trader.data.universe', 'Universe'),
    ('trader.data.data_access', 'SecurityDefinition'),
})


def _load_stored_object(blob: bytes) -> Any:
    return restricted_loads(
        blob, OBJECT_STORE_GLOBALS,
        'the types the object store writes (OBJECT_STORE_GLOBALS in trader/data/duckdb_store.py)')


class DuckDBObjectStore(ObjectStore):
    """Key-value object storage backed by DuckDB.

    Objects are serialized with ``dill`` and stored as BLOBs in the
    ``object_store`` table. They are read back through the restricted
    unpickler, admitting only ``OBJECT_STORE_GLOBALS``: unpickling is running
    a program, and a row in this table can come from a restored backup or a
    copied database as easily as from ``write``. Until 2026-11-15 ``read`` was
    a bare ``dill.loads`` (docs/AUDIT_2026-11-14.md B5.8).
    """

    TABLE_NAME = 'object_store'

    def __init__(self, db_path: Optional[str] = None, *, report=False):
        self.db_path = db_path or _default_db_path()
        self._db = DuckDBConnection.get_instance(self.db_path)
        self._report = report
        if not self._report:
            self._ensure_table()

    def _ensure_table(self):
        self._db.execute_atomic(lambda conn: conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {self.TABLE_NAME} (
                key VARCHAR PRIMARY KEY,
                data BLOB NOT NULL
            )
        """))

    # --------------------------------------------------------------------- #
    # ObjectStore interface
    # --------------------------------------------------------------------- #

    def read(self, key: str) -> Any:
        def _read(conn):
            result = conn.execute(
                f"SELECT data FROM {self.TABLE_NAME} WHERE key = ?",
                [key],
            )
            return result.fetchone()
        row = self._db.execute_atomic(_read)
        if row is None:
            return None
        return self._decode(key, row[0])

    def public_items(self, *, report=False) -> dict[str, Any]:
        """A single snapshot of the catalogue, excluding internal keys."""
        query = f"SELECT key, data FROM {self.TABLE_NAME} WHERE NOT starts_with(key, '_') ORDER BY key"
        if self._report or report:
            rows = self._db.read_optional_report(self.TABLE_NAME, query)
        else:
            rows = self._db.execute(query, fetch='all')
        return {key: self._decode(key, blob) for key, blob in rows}

    def _decode(self, key: str, blob) -> Any:
        try:
            return _load_stored_object(bytes(blob))
        except DillDeserializationError as ex:
            raise DillDeserializationError(
                f'object_store key {key!r} in {self.db_path} was not loaded: {ex}') from ex

    def write(self, key: str, data: Any, **kwargs) -> None:
        blob = dill.dumps(data)
        # Refuse here what read() would refuse. A blob that stores but never
        # loads makes its key unreadable for every later reader (a universe
        # that no longer resolves anything), and the place to find out is the
        # writer's traceback, before the previous value is replaced.
        try:
            _load_stored_object(blob)
        except DillDeserializationError as ex:
            raise DillDeserializationError(
                f'object_store key {key!r} was not written: {ex}') from ex
        self._db.execute_atomic(lambda conn: conn.execute(
            f"""
            INSERT OR REPLACE INTO {self.TABLE_NAME} (key, data)
            VALUES (?, ?)
            """,
            [key, blob],
        ))

    def delete(self, key: str) -> None:
        self._db.execute(
            f"DELETE FROM {self.TABLE_NAME} WHERE key = ?",
            [key],
        )

    def list_symbols(self) -> list[str]:
        def _list(conn):
            result = conn.execute(
                f"SELECT key FROM {self.TABLE_NAME} ORDER BY key"
            )
            return [row[0] for row in result.fetchall()]
        return self._db.execute_atomic(_list)
