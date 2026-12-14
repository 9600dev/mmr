"""Fakes shared by tests/test_rebalance_*.py (not collected: no test_ prefix)."""
from __future__ import annotations

import copy
import datetime as dt
import json
from pathlib import Path
from typing import Any, Mapping, Optional, Sequence

from trader.rebalance.ports import Execution, ExecutionEvidence, Fill, OrderObservation, ProposalRecord

SHA = 'a' * 64
TODAY = dt.date(2026, 9, 29)          # a Tuesday; 2026-09-28 was the previous session
AS_OF = '2026-09-28'
ACCOUNT = 'DUM000001'
T0 = dt.datetime(2026, 9, 1, 14, 30, tzinfo=dt.timezone.utc)      # 10:30 ET on Sep 1


def make_doc(**over: Any) -> dict:
    doc = {
        'schema': 'mmr.targets.v1',
        'sleeve': 's2p',
        'as_of': AS_OF,
        'generated_at': '2026-09-28T21:05:00Z',
        'strategy': {'family': 'equity', 'id': 's2p_top_quintile', 'module': 'strategies.lowfreq_s2p',
                     'class': 'S2PTopQuintile', 'params': {'quantile': 0.2}, 'source_sha256': SHA},
        'capital_usd': 10_000.0,
        'prices_as_of': AS_OF,
        'weights': {'AAPL': 0.5, 'MSFT': 0.3},
        'notes': 'test',
    }
    doc.update(copy.deepcopy(over))
    return doc


def write_targets(tmp_path: Path, doc: Mapping[str, Any] | None = None, name: str = f'{AS_OF}.json',
                  sleeve_dir: bool = False) -> Path:
    doc = dict(doc or make_doc())
    folder = tmp_path / doc['sleeve'] if sleeve_dir else tmp_path
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / name
    path.write_text(json.dumps(doc), encoding='utf-8')
    return path


def executed(pid: int, symbol: str, action: str, qty: float, group: str = 'sleeve_s2p',
             source: str = 'rebalance:s2p:2026-08-31', status: str = 'EXECUTED',
             order_ids: Sequence[int] | None = None) -> ProposalRecord:
    """A proposal record; EXECUTED ones carry a broker order id (900 + pid) unless told otherwise."""
    if order_ids is None:
        order_ids = (900 + pid,) if status == 'EXECUTED' else ()
    return ProposalRecord(id=pid, symbol=symbol, action=action, quantity=qty, status=status,
                          source=source, group=group, created_at=dt.datetime(2026, 9, 1, 10, 0),
                          metadata={'submission_quantity': float(qty), 'con_id': 1}, order_ids=tuple(order_ids))


def receipt(exec_id: str, order_id: int, shares: float, price: float | None = 100.0,
            cum_qty: float | None = None, when: dt.datetime | None = None, account: str = ACCOUNT) -> Execution:
    """One IB execution receipt; cum_qty defaults to shares (a single-execution order)."""
    return Execution(exec_id=exec_id, order_id=order_id, shares=shares,
                     cum_qty=shares if cum_qty is None else cum_qty, price=price,
                     time=when or T0, account=account, perm_id=order_id * 10)


def observed(order_id: int, symbol: str, action: str, status: str = 'Filled', filled: float = 0.0,
             known: bool = True, ambiguous: bool = False, total: float | None = None) -> OrderObservation:
    return OrderObservation(order_id=order_id, symbol=symbol, action=action, status=status, filled=filled,
                            fill_quantity_known=known, con_id=1, identity_ambiguous=ambiguous,
                            total_quantity=filled if total is None else total)


def evidence(orders: Sequence[OrderObservation] = (), executions: Sequence[Execution] = (), *,
             receipts_available: bool = True, history_complete: bool = True, account_confirmed: bool = True,
             orders_complete: bool = True, complete: bool | None = None, account: str = ACCOUNT,
             observed_at: str = '2026-09-29T14:35:00+00:00',
             replay_scope: str = 'broker_available_recent_history') -> ExecutionEvidence:
    """``complete`` defaults to what the runtime would compute from the other flags and the rows."""
    if complete is None:
        complete = (receipts_available and history_complete and account_confirmed and orders_complete
                    and not any(o.identity_ambiguous for o in orders))
    return ExecutionEvidence(account=account, account_confirmed=account_confirmed,
                             receipts_available=receipts_available, history_complete=history_complete,
                             orders_complete=orders_complete, observed_at=observed_at,
                             orders=tuple(orders), executions=tuple(executions), complete=complete,
                             replay_scope=replay_scope)


def filled_order(order_id: int, symbol: str, action: str, shares: float, price: float = 100.0,
                 exec_id: str | None = None, when: dt.datetime | None = None
                 ) -> tuple[OrderObservation, Execution]:
    """The common consistent case: a Filled observation and the single receipt that covers it."""
    return (observed(order_id, symbol, action, 'Filled', filled=shares),
            receipt(exec_id or f'x{order_id}', order_id, shares, price, when=when))


class FakeGateway:
    """Implements the ports over in-memory state and records every call.

    ``fills`` seeds the sleeve_fills journal (sleeve -> ticker -> signed sum);
    ``record_fills`` appends to it exactly like the real store (exec_id idempotent).
    ``rows`` seeds it with ROWS (:func:`journaled`): the journal check is by execution id, so a test
    that means "this execution is in the journal" has to say which execution. A journal seeded as SUMS
    has no execution ids: ``sleeve_fills`` answers the part of a sum that no row explains with one row
    whose id is never a receipt's - shares the journal holds that no execution of the broker accounts for.
    ``evidence`` is what ``execution_evidence`` returns (default: nothing observed,
    everything complete); ``fail_evidence`` makes it raise like a dead RPC.
    ``splits`` is the split history (``corporate_splits`` rows by ticker, :func:`split`); the default
    is a history that can be read and records no split. ``fail_splits`` makes the read raise, like a
    history database that is not there.
    """

    FORBIDDEN = ('approve', 'buy', 'sell', 'cancel', 'cancel_all', 'close_position', 'reject',
                 'place_order', 'place_expressive_order', 'place_standalone_order',
                 'place_protective_order', 'emergency_close_position')

    def __init__(self, proposals: Sequence[ProposalRecord] = (), positions: Optional[Mapping[str, float]] = None,
                 prices: Optional[Mapping[str, Optional[float]]] = None, fail_positions: bool = False,
                 fills: Optional[Mapping[str, Mapping[str, float]]] = None,
                 evidence: ExecutionEvidence | None = None, fail_evidence: bool = False,
                 net_liquidation: Optional[float] = None, rows: Sequence[Fill] = (),
                 splits: Optional[Mapping[str, Sequence[Mapping[str, Any]]]] = None, fail_splits: bool = False):
        self.splits = {ticker: list(records) for ticker, records in (splits or {}).items()}
        self.fail_splits = fail_splits
        self.proposals = list(proposals)
        self.positions = dict(positions or {})
        self.prices = dict(prices or {})
        self.fail_positions = fail_positions
        self.fail_evidence = fail_evidence
        self.journal: dict[str, dict[str, float]] = {s: dict(t) for s, t in (fills or {}).items()}
        self.recorded: list[Fill] = []
        self.seeded_rows: list[Fill] = []
        for row in rows:
            self._seed(row)
        self.evidence_ = evidence if evidence is not None else globals()['evidence']()
        self.net_liquidation = net_liquidation
        self.calls: list[tuple[str, dict]] = []
        self.groups: dict[str, str] = {}
        self.closed = False
        self._next_id = 100

    def __getattr__(self, name: str):
        if name in self.FORBIDDEN:
            raise AssertionError(f'rebalancer invoked forbidden gateway method {name!r}')
        raise AttributeError(name)

    def proposals_in_group(self, group: str) -> Sequence[ProposalRecord]:
        self.calls.append(('proposals_in_group', {'group': group}))
        return [p for p in self.proposals if p.group == group]

    def stock_positions(self) -> Mapping[str, float]:
        self.calls.append(('stock_positions', {}))
        if self.fail_positions:
            raise ConnectionError('trader_service unreachable')
        return dict(self.positions)

    def account_net_liquidation(self) -> Optional[float]:
        self.calls.append(('account_net_liquidation', {}))
        return self.net_liquidation

    def execution_evidence(self, order_ids: Sequence[int]) -> ExecutionEvidence:
        self.calls.append(('execution_evidence', {'order_ids': list(order_ids)}))
        if self.fail_evidence:
            raise ConnectionError('trader_service RPC timed out')
        return self.evidence_

    def price(self, ticker: str) -> Optional[float]:
        self.calls.append(('price', {'ticker': ticker}))
        return self.prices.get(ticker)

    def price_many(self, tickers: Sequence[str]) -> Mapping[str, Optional[float]]:
        from trader.rebalance.plan import price_each
        return price_each(self, tickers)

    def sleeve_holdings(self, sleeve: str) -> Mapping[str, float]:
        self.calls.append(('sleeve_holdings', {'sleeve': sleeve}))
        return {t: q for t, q in self.journal.get(sleeve, {}).items() if q != 0}

    def _seed(self, row: Fill) -> None:
        """A row that was in the journal before the test began: in the sums, and not in ``recorded``."""
        self.seeded_rows.append(row)
        book = self.journal.setdefault(row.sleeve, {})
        book[row.ticker] = book.get(row.ticker, 0.0) + row.quantity

    def sleeve_fills(self, sleeve: str) -> Sequence[Fill]:
        self.calls.append(('sleeve_fills', {'sleeve': sleeve}))
        rows = [f for f in [*self.seeded_rows, *self.recorded] if f.sleeve == sleeve]
        explained: dict[str, float] = {}
        for f in rows:
            explained[f.ticker] = explained.get(f.ticker, 0.0) + f.quantity
        for ticker, total in sorted(self.journal.get(sleeve, {}).items()):
            rest = total - explained.get(ticker, 0.0)
            if not abs(rest) <= 1e-12:                       # seeded as a sum (a NaN one too): no execution id of the broker's
                rows.append(journaled(f'{SEEDED_AS_A_SUM}:{sleeve}:{ticker}', ticker, rest, sleeve=sleeve))
        return rows

    def splits_for(self, tickers: Sequence[str]) -> Mapping[str, Sequence[Mapping[str, Any]]]:
        self.calls.append(('splits_for', {'tickers': list(tickers)}))
        if self.fail_splits:
            raise FileNotFoundError('history database not found')
        wanted = {str(ticker).upper() for ticker in tickers}
        return {ticker: list(records) for ticker, records in self.splits.items() if ticker.upper() in wanted}

    def record_fills(self, fills: Sequence[Fill]) -> int:
        self.calls.append(('record_fills', {'n': len(fills)}))
        seen = {f.exec_id for f in [*self.seeded_rows, *self.recorded]}
        inserted = 0
        for f in fills:
            if f.exec_id in seen:
                continue
            seen.add(f.exec_id)
            self.recorded.append(f)
            book = self.journal.setdefault(f.sleeve, {})
            book[f.ticker] = book.get(f.ticker, 0.0) + f.quantity
            inserted += 1
        return inserted

    def ensure_group(self, group: str, description: str) -> None:
        self.calls.append(('ensure_group', {'group': group, 'description': description}))
        self.groups.setdefault(group, description)

    def propose(self, **kw: Any) -> int:
        self.calls.append(('propose', dict(kw)))
        self._next_id += 1
        self.proposals.append(ProposalRecord(
            id=self._next_id, symbol=kw['symbol'], action=kw['action'], quantity=kw['quantity'],
            status='PENDING', source=kw['source'], group=kw['group'], metadata=dict(kw['metadata'])))
        return self._next_id

    def close(self) -> None:
        self.closed = True

    @property
    def propose_calls(self) -> list[dict]:
        return [kw for name, kw in self.calls if name == 'propose']

    @property
    def method_names(self) -> set[str]:
        return {name for name, _ in self.calls}


SEEDED_AS_A_SUM = 'seeded-as-a-sum'      # the exec_id prefix of the row a seeded SUM is answered with


def journaled(exec_id: str, ticker: str, quantity: float, sleeve: str = 's2p', order_id: int | str = 0,
              proposal_id: int = 0, trade_date: dt.date = dt.date(2026, 9, 1)) -> Fill:
    """One journal ROW, for ``FakeGateway(rows=[...])``: the execution ``exec_id`` is in the journal of
    ``sleeve`` with these signed shares (+ bought, - sold), traded on ``trade_date``."""
    return Fill(sleeve=sleeve, ticker=ticker, trade_date=trade_date, quantity=float(quantity), price=100.0,
                commission=None, exec_id=exec_id, order_id=str(order_id), proposal_id=proposal_id, recorded_at=T0)


def split(ticker: str, execution_date: Any, split_to: Any, split_from: Any) -> dict:
    """One row of ``corporate_splits`` as it is stored: ``split('AAPL', date(2026, 9, 15), 2, 1)`` is a
    2-for-1 split, ``split('X', day, 1, 10)`` a 1-for-10 reverse split."""
    return {'ticker': ticker, 'execution_date': execution_date, 'split_to': split_to, 'split_from': split_from}


CORPORATE_SPLITS_DDL = """CREATE TABLE IF NOT EXISTS corporate_splits (
        ticker VARCHAR, conid VARCHAR, execution_date DATE,
        split_to DOUBLE, split_from DOUBLE, fetched_at TIMESTAMPTZ,
        PRIMARY KEY (ticker, execution_date))"""       # the schema scripts/fetch_splits.py creates


def history_database(path: Path | str, splits: Sequence[Mapping[str, Any]] = (), table: bool = True) -> str:
    """A history DuckDB at ``path`` holding ``corporate_splits`` (the schema ``scripts/fetch_splits.py``
    creates) with ``splits`` (:func:`split` rows) - what the production adapter reads the split history
    from. ``table=False`` leaves the database without the table."""
    import duckdb
    con = duckdb.connect(str(path))
    try:
        if table:
            con.execute(CORPORATE_SPLITS_DDL)
            for record in splits:
                con.execute('INSERT INTO corporate_splits VALUES (?, NULL, ?, ?, ?, now())',
                            [record['ticker'], record['execution_date'], record['split_to'], record['split_from']])
    finally:
        con.close()
    return str(path)


def held(sleeve: str = 's2p', **tickers: float) -> dict[str, dict[str, float]]:
    """Journal seed helper: held(AAPL=30, MSFT=5) -> {'s2p': {'AAPL': 30.0, 'MSFT': 5.0}}."""
    return {sleeve: {t: float(q) for t, q in tickers.items()}}
