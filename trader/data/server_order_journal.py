"""Durable server intent claims and broker IDs, before any broker submission."""
from __future__ import annotations

import json
import math
import numbers
import sys
import time
from decimal import Decimal

import deal

from trader.data.execution_journal import ExecutionJournal


# What a physical reservation may say about its order, stated as contracts on
# the function every reservation passes through (both journals call it before
# they record anything). The body decides; these say what it must have decided,
# so a change that records a scope which cannot bound a send - no instrument, a
# NaN, zero or sentinel-sized quantity, a side that is neither BUY nor SELL -
# fails where it happens instead of surfacing as an exit sized around nothing.
#
# The only refusal is ValueError: `reserve_broker_order` treats every other
# exception from a journal as a storage outage and falls back to memory.
# TypeError and OverflowError are listed because they are what the body does
# today for two inputs no caller passes (an unhashable `action`; an int
# `quantity` too large for a float), not because they are intended.
# `deal.raises` matches exact types: an argument whose own `__hash__`,
# `__eq__`, `__bool__` or `__le__` raises anything else leaves as
# `RaisesContractError` where the body alone lets the original exception out,
# and if that was a SUBCLASS of ValueError, a refusal by rule becomes what
# `reserve_broker_order` takes for a storage outage. No caller can pass such
# an object either: the arguments are a conId, `order.action`, `num()` of the
# quantity, a bool and a str.
#
# Every test a clause makes of an ARGUMENT is the body's own test, written
# with the body's own operators and in the body's order (`conid <= 0`,
# membership in the SET {'BUY', 'SELL'}, the truth value of the reference).
# A paraphrase is the same for every value a caller passes and is not the
# same for every object: `x in ('BUY', 'SELL')` compares where the set hashes
# first, and `reference != ''` is not `bool(reference)` for a str subclass. A
# clause that asked its own question could contradict the body about an input
# the body had decided, and turn its ValueError into a contract error. For
# the same reason a recorded field is compared with its argument the way a
# container compares (the same object, or an equal one). One clause still
# says more than the body's tests: the recorded quantity equals `float()` of
# the one given. No NaN equals itself, so an object that compares as a finite
# positive number and converts to NaN is refused here where the body alone
# would record the NaN. No caller can pass one (`num()` gives a plain float).
#
# Where this runs matters to every other contract in the process.
# `reserve_broker_order` calls the durable journal through
# `asyncio.to_thread`, so these conditions are evaluated on a worker thread,
# and deal has ONE switch for the whole process (`deal._state.state.debug`),
# which it turns off while it evaluates any contract's conditions. While a
# worker thread is inside these - microseconds per reserved order, longer if
# the thread is descheduled there - a contracted function called on the
# event-loop thread runs unchecked, and this one runs unchecked while the
# loop thread is inside a contract of its own. Nothing is raised falsely and
# every body still runs: a call that keeps its contract is unaffected, one
# that breaks it goes unreported. What is lost is the second opinion, not the
# rule. Measured: with one thread calling this function in a loop, a violated
# precondition of `order_math._floor_shares_for_notional` on another thread
# went unreported in more than nine calls in ten (in none without that
# thread).
@deal.raises(ValueError, TypeError, OverflowError)
@deal.reason(
    ValueError,
    lambda conid, action, quantity, is_exit, broker_reference: (
        not (conid is None and action is None and quantity is None and is_exit is None)
        and not (isinstance(conid, int) and not isinstance(conid, bool) and not conid <= 0
                 and action in {'BUY', 'SELL'}
                 and isinstance(is_exit, bool)
                 and isinstance(quantity, (float, int)) and not isinstance(quantity, bool)
                 and math.isfinite(quantity) and 0 < quantity < sys.float_info.max
                 and isinstance(broker_reference, str) and bool(broker_reference))),
    message='refused a scope that is exact, or the unscoped (legacy) form')
@deal.ensure(
    lambda _: (_.result is None) == (
        _.conid is None and _.action is None and _.quantity is None and _.is_exit is None),
    message='only the all-None scope may be recorded as unscoped')
@deal.ensure(
    lambda _: _.result is None or set(_.result) == {'conid', 'action', 'quantity', 'is_exit', 'broker_reference'},
    message='a scoped reservation carries exactly its five fields')
@deal.ensure(
    lambda _: _.result is None or (
        isinstance(_.conid, int) and not isinstance(_.conid, bool) and not _.conid <= 0
        and (_.result['conid'] is _.conid or _.result['conid'] == _.conid)),
    message='a scoped reservation names an exact positive conId')
@deal.ensure(
    lambda _: _.result is None or (
        _.action in {'BUY', 'SELL'} and (_.result['action'] is _.action or _.result['action'] == _.action)),
    message='a scoped reservation is a BUY or a SELL')
@deal.ensure(
    lambda _: _.result is None or (
        isinstance(_.quantity, (float, int)) and not isinstance(_.quantity, bool)
        and math.isfinite(_.quantity) and 0 < _.quantity < sys.float_info.max
        and type(_.result['quantity']) is float and _.result['quantity'] == float(_.quantity)),
    message='a scoped reservation has a finite positive quantity below the unset sentinel')
@deal.ensure(
    lambda _: _.result is None or (
        isinstance(_.is_exit, bool) and _.result['is_exit'] in (0, 1) and _.result['is_exit'] == int(_.is_exit)),
    message='a scoped reservation says whether it is an exit')
@deal.ensure(
    lambda _: _.result is None or (
        isinstance(_.broker_reference, str) and bool(_.broker_reference)
        and (_.result['broker_reference'] is _.broker_reference
             or _.result['broker_reference'] == _.broker_reference)),
    message='a scoped reservation carries the reference the broker order will carry')
def _reservation_metadata(conid, action, quantity, is_exit, broker_reference):
    if conid is None and action is None and quantity is None and is_exit is None:
        return None
    if (not isinstance(conid, int) or isinstance(conid, bool) or conid <= 0
            or action not in {'BUY', 'SELL'} or not isinstance(is_exit, bool)
            or not isinstance(quantity, (float, int)) or isinstance(quantity, bool)
            or not math.isfinite(quantity) or not 0 < quantity < sys.float_info.max
            or not isinstance(broker_reference, str) or not broker_reference):
        raise ValueError('reservation requires exact conId, action and finite positive quantity')
    return {'conid': conid, 'action': action, 'quantity': float(quantity),
            'is_exit': int(is_exit), 'broker_reference': broker_reference}


def _plain_outcome_value(value):
    """What the journal writes for a value of an outcome that JSON cannot
    encode: a number as a plain number, anything else as its text.

    ``json.dumps`` calls this only for a value it does not know, so what it
    already writes is written exactly as before. The outcome of a request is
    recorded after its order has been sent; with no fallback, a numpy integer
    or a 32-bit float in it (a resize echoes its target) raised there and the
    request was filed UNKNOWN for an order that was working (BUG-186). Never
    raises: a number that cannot be read as one is written as its text.
    """
    try:
        if isinstance(value, numbers.Integral):
            return int(value)
        if isinstance(value, (numbers.Real, Decimal)):
            return float(value)
    except Exception:
        pass
    try:
        return str(value)
    except Exception:
        return f'<{type(value).__name__}>'


class EmergencyOrderJournal:
    """Process-local exit recovery when storage is unavailable.

    This deliberately cannot authorize opens or claim crash durability. Broker
    orderRef carries the same intent ID so reconciliation can recover after a
    process loss while the durable journal is unavailable.
    """
    def __init__(self):
        self.rows: dict[str, dict] = {}
        self._reservations: dict[tuple, dict] = {}

    def claim(self, intent_id: str, fingerprint: str, account: str) -> bool:
        row = self.rows.get(intent_id)
        if row is not None:
            if row['fingerprint'] != fingerprint or row['account'] != account:
                raise ValueError('intent ID reused with a different account or payload')
            if row['status'] == 'RETRYABLE' and not row['orders']:
                row['status'] = 'CLAIMED'
                return True
            return False
        self.rows[intent_id] = dict(fingerprint=fingerprint, account=account,
                                   status='CLAIMED', orders=[], error='', outcome=None)
        return True

    def get(self, intent_id: str) -> dict | None:
        return self.rows.get(intent_id)

    def reserve_order(self, intent_id: str, order_id: int, client_id: int, *,
                      conid=None, action=None, quantity=None, is_exit=None, broker_reference=None) -> None:
        row = self.rows[intent_id]
        metadata = _reservation_metadata(conid, action, quantity, is_exit, broker_reference or intent_id)
        key = (intent_id, client_id, order_id)
        prior = self._reservations.get(key)
        if prior is not None and metadata is not None and any(prior[name] != value for name, value in metadata.items()):
            raise ValueError('physical reservation metadata is immutable')
        if prior is None:
            self._reservations[key] = dict(intent_id=intent_id, client_id=client_id,
                                          order_id=order_id, settled=0, reserved_at=time.time(),
                                          **(metadata or {
                                              'conid': None, 'action': None, 'quantity': None,
                                              'is_exit': None, 'broker_reference': None}))
        identity = dict(orderId=order_id, clientId=client_id)
        if identity not in row['orders']:
            row['orders'].append(identity)
        row['status'] = 'SUBMITTING'

    def max_order_id(self, client_id: int) -> int:
        """Highest broker order id this journal holds for ``client_id`` (0 if
        none), settled reservations included.

        An id reserved here was never written to the durable journal, so
        ``ServerOrderJournal.max_order_id`` does not know it: the exit that
        went out as order 53 while the reservation could not be written was
        followed, after the gateway's counter restarted, by another order 53
        from the same process. A finished order keeps its id out of use like a
        working one (the journals key a physical order by client and order
        id), so ``settled`` is not looked at.
        """
        return max((int(item['order_id']) for item in list(self._reservations.values())
                    if item['client_id'] == client_id), default=0)

    def finish(self, intent_id: str, status: str, error: str = '', outcome=None) -> None:
        self.rows[intent_id].update(status=status, error=error, outcome=outcome)

    def discard_order(self, intent_id: str, order_id: int, client_id: int) -> None:
        row = self.rows[intent_id]
        row['orders'] = [order for order in row['orders']
                         if order != {'orderId': order_id, 'clientId': client_id}]
        self._reservations.pop((intent_id, client_id, order_id), None)

    def reservations(self, account: str) -> list[dict]:
        return self.list_reservations(account, include_settled=False)

    def list_reservations(self, account: str | None, include_settled: bool = False) -> list[dict]:
        # In-memory claims have no durable creation checkpoint: created_at is
        # None so nothing downstream can treat them as provably recent.
        return [dict(item, account=self.rows[item['intent_id']]['account'],
                     leg_count=len(self.rows[item['intent_id']]['orders']),
                     created_at=None, intent_status=self.rows[item['intent_id']]['status'],
                     intent_error=self.rows[item['intent_id']]['error'])
                for item in self._reservations.values()
                if (include_settled or not item['settled'])
                and (account is None or self.rows[item['intent_id']]['account'] == account)]

    def settle_reservations(self, keys: list[tuple]) -> None:
        for key in keys:
            if key in self._reservations:
                self._reservations[key]['settled'] = 1

    def record_settlement(self, intent_id: str, client_id: int, order_id: int, *,
                          account: str, reason: str, actor: str, evidence: dict | None = None) -> dict:
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError('reservation settlement requires a non-empty reason')
        self.settle_reservations([(intent_id, client_id, order_id)])
        return dict(intent_id=intent_id, client_id=client_id, order_id=order_id, account=account,
                    reason=reason.strip(), actor=actor, evidence=evidence or {}, settled_at=time.time())


class ServerOrderJournal:
    def __init__(self, database_path: str):
        self.journal = ExecutionJournal(database_path)
        with self.journal.transaction() as conn:
            conn.execute('''CREATE TABLE IF NOT EXISTS server_order_intents (
                intent_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL,
                account TEXT NOT NULL, status TEXT NOT NULL,
                orders TEXT NOT NULL DEFAULT '[]', error TEXT NOT NULL DEFAULT '',
                outcome TEXT, created_at REAL)''')
            columns = {row['name'] for row in conn.execute('PRAGMA table_info(server_order_intents)')}
            if 'outcome' not in columns:
                conn.execute('ALTER TABLE server_order_intents ADD COLUMN outcome TEXT')
            if 'created_at' not in columns:
                # Historical claims have no trustworthy creation checkpoint.
                # A migration/replay timestamp would grant false provenance.
                conn.execute('ALTER TABLE server_order_intents ADD COLUMN created_at REAL')
            existed = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='server_order_reservations'").fetchone()
            conn.execute('''CREATE TABLE IF NOT EXISTS server_order_reservations (
                intent_id TEXT NOT NULL, client_id INTEGER NOT NULL, order_id INTEGER NOT NULL,
                conid INTEGER, action TEXT, quantity REAL, is_exit INTEGER, broker_reference TEXT,
                settled INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(intent_id,client_id,order_id))''')
            reservation_columns = {row['name'] for row in conn.execute('PRAGMA table_info(server_order_reservations)')}
            if 'broker_reference' not in reservation_columns:
                conn.execute('ALTER TABLE server_order_reservations ADD COLUMN broker_reference TEXT')
            if 'reserved_at' not in reservation_columns:
                # When the physical ID was claimed, i.e. the earliest the send
                # could have happened. Pre-existing rows stay NULL: no
                # provenance, so no absence-based settlement can ever apply.
                conn.execute('ALTER TABLE server_order_reservations ADD COLUMN reserved_at REAL')
            conn.execute('CREATE INDEX IF NOT EXISTS server_unsettled_reservations '
                         'ON server_order_reservations(settled,intent_id)')
            # Every retirement of executable capacity that did NOT come from
            # exact broker final-quantity evidence is recorded here with who
            # asked and why. The reservation row itself only knows it is
            # settled; this table is the audit trail behind that bit.
            conn.execute('''CREATE TABLE IF NOT EXISTS server_reservation_settlements (
                intent_id TEXT NOT NULL, client_id INTEGER NOT NULL, order_id INTEGER NOT NULL,
                account TEXT NOT NULL, reason TEXT NOT NULL, actor TEXT NOT NULL,
                evidence TEXT, settled_at REAL NOT NULL)''')
            if not existed:
                # Old claims prove an attempted physical identity, not its
                # instrument/side/size. Never manufacture those at migration.
                for row in conn.execute('SELECT intent_id,orders FROM server_order_intents').fetchall():
                    for leg in json.loads(row['orders']):
                        conn.execute('INSERT INTO server_order_reservations(intent_id,client_id,order_id) VALUES (?,?,?)',
                                     (row['intent_id'], leg['clientId'], leg['orderId']))

    def claim(self, intent_id: str, fingerprint: str, account: str) -> bool:
        with self.journal.transaction() as conn:
            row = conn.execute('SELECT fingerprint, account, status, orders FROM server_order_intents WHERE intent_id=?',
                               (intent_id,)).fetchone()
            if row is not None:
                if row['fingerprint'] != fingerprint or row['account'] != account:
                    raise ValueError('intent ID reused with a different account or payload')
                if row['status'] == 'RETRYABLE' and not json.loads(row['orders']):
                    conn.execute('UPDATE server_order_intents SET status=? WHERE intent_id=?',
                                 ('CLAIMED', intent_id))
                    return True
                return False
            conn.execute('INSERT INTO server_order_intents(intent_id,fingerprint,account,status,created_at) '
                         'VALUES (?,?,?,?,?)', (intent_id, fingerprint, account, 'CLAIMED', time.time()))
            return True

    def get(self, intent_id: str) -> dict | None:
        with self.journal.transaction() as conn:
            row = conn.execute('SELECT * FROM server_order_intents WHERE intent_id=?', (intent_id,)).fetchone()
            if row is None:
                return None
            result = dict(row)
            result['orders'] = json.loads(result['orders'])
            result['outcome'] = json.loads(result['outcome']) if result['outcome'] else None
            return result

    def max_order_id(self, client_id: int) -> int:
        """Highest broker order id ever reserved for ``client_id`` (0 if none).

        IB hands out the next order id from the gateway's own counter, and a
        recreated gateway can restart that counter: ids 1946 and 1950-1952
        were issued twice on 2026-11-14, before and after a redeploy. The
        journals key physical orders by (client, order id), so the allocator
        floors new ids above everything recorded here.
        """
        with self.journal.transaction() as conn:
            row = conn.execute('SELECT max(order_id) AS top FROM server_order_reservations WHERE client_id=?',
                               (int(client_id),)).fetchone()
        return int(row['top'] or 0) if row is not None else 0

    def get_many(self, intent_ids: list[str]) -> dict[str, dict]:
        """Read exact claim provenance and reserved broker IDs in one transaction."""
        if any(not isinstance(value, str) or not value for value in intent_ids):
            raise ValueError('broker intent IDs must be nonempty strings')
        ids = list(dict.fromkeys(intent_ids))
        if not ids:
            return {}
        result = {}
        with self.journal.transaction() as conn:
            # Keep one coherent read even when the broker returns more IDs
            # than an older SQLite build permits in one parameter list.
            for offset in range(0, len(ids), 500):
                chunk = ids[offset:offset + 500]
                placeholders = ','.join('?' for _ in chunk)
                rows = conn.execute(
                    'SELECT intent_id,account,orders,created_at FROM server_order_intents '
                    f'WHERE intent_id IN ({placeholders})', chunk).fetchall()
                for row in rows:
                    item = dict(row)
                    item['orders'] = json.loads(item['orders'])
                    result[item['intent_id']] = item
        return result

    def reserve_order(self, intent_id: str, order_id: int, client_id: int, *,
                      conid=None, action=None, quantity=None, is_exit=None, broker_reference=None) -> None:
        metadata = _reservation_metadata(conid, action, quantity, is_exit, broker_reference or intent_id)
        with self.journal.transaction() as conn:
            row = conn.execute('SELECT orders FROM server_order_intents WHERE intent_id=?', (intent_id,)).fetchone()
            if row is None:
                raise ValueError('broker submission has no durable intent claim')
            prior = conn.execute('SELECT * FROM server_order_reservations WHERE intent_id=? AND client_id=? AND order_id=?',
                                 (intent_id, client_id, order_id)).fetchone()
            if prior is not None and metadata is not None and any(prior[name] != value for name, value in metadata.items()):
                raise ValueError('physical reservation metadata is immutable')
            if prior is None:
                values = metadata or {'conid': None, 'action': None, 'quantity': None,
                                      'is_exit': None, 'broker_reference': None}
                conn.execute('INSERT INTO server_order_reservations '
                             '(intent_id,client_id,order_id,conid,action,quantity,is_exit,broker_reference,reserved_at) '
                             'VALUES (?,?,?,?,?,?,?,?,?)',
                             (intent_id, client_id, order_id, values['conid'], values['action'],
                              values['quantity'], values['is_exit'], values['broker_reference'], time.time()))
            orders = json.loads(row['orders'])
            identity = {'orderId': order_id, 'clientId': client_id}
            if identity not in orders:
                orders.append(identity)
            conn.execute('UPDATE server_order_intents SET orders=?,status=? WHERE intent_id=?',
                         (json.dumps(orders), 'SUBMITTING', intent_id))

    def finish(self, intent_id: str, status: str, error: str = '', outcome=None) -> None:
        # This write follows the placement: an order may already be at the
        # broker. It must not fail on what the outcome HOLDS - a value JSON
        # cannot encode is written through `_plain_outcome_value` (BUG-186).
        with self.journal.transaction() as conn:
            conn.execute('UPDATE server_order_intents SET status=?,error=?,outcome=? WHERE intent_id=?',
                         (status, error,
                          json.dumps(outcome, default=_plain_outcome_value) if outcome is not None else None,
                          intent_id))

    def discard_order(self, intent_id: str, order_id: int, client_id: int) -> None:
        """Release only an ID proven not to have crossed the broker boundary."""
        with self.journal.transaction() as conn:
            row = conn.execute('SELECT orders FROM server_order_intents WHERE intent_id=?', [intent_id]).fetchone()
            orders = [order for order in json.loads(row['orders'])
                      if order != {'orderId': order_id, 'clientId': client_id}]
            conn.execute('UPDATE server_order_intents SET orders=? WHERE intent_id=?',
                         [json.dumps(orders), intent_id])
            conn.execute('DELETE FROM server_order_reservations WHERE intent_id=? AND client_id=? AND order_id=?',
                         (intent_id, client_id, order_id))

    def reservations(self, account: str) -> list[dict]:
        """Only unsettled physical attempts; intent completion is not broker proof."""
        return self.list_reservations(account, include_settled=False)

    def list_reservations(self, account: str | None, include_settled: bool = False) -> list[dict]:
        """Physical attempts joined with their intent's provenance.

        ``created_at`` is the intent CLAIM time (a lower bound for when the
        reservation was made); legacy claims carry None. ``account=None``
        lists every account — operator inspection only, never capacity math.
        """
        with self.journal.transaction() as conn:
            clauses, params = [], []
            if not include_settled:
                clauses.append('r.settled=0')
            if account is not None:
                clauses.append('i.account=?')
                params.append(account)
            where = ('WHERE ' + ' AND '.join(clauses)) if clauses else ''
            rows = conn.execute(f'''SELECT r.*,i.account,i.orders,i.created_at,
                i.status AS intent_status,i.error AS intent_error
                FROM server_order_reservations r
                JOIN server_order_intents i ON i.intent_id=r.intent_id {where}''', params).fetchall()
            result = []
            for row in rows:
                item = dict(row)
                item['leg_count'] = len(json.loads(item.pop('orders')))
                result.append(item)
            return result

    def settle_reservations(self, keys: list[tuple]) -> None:
        """Called only after exact, unambiguous broker final-quantity evidence."""
        with self.journal.transaction() as conn:
            conn.executemany('UPDATE server_order_reservations SET settled=1 '
                             'WHERE intent_id=? AND client_id=? AND order_id=?', keys)

    def record_settlement(self, intent_id: str, client_id: int, order_id: int, *,
                          account: str, reason: str, actor: str, evidence: dict | None = None) -> dict:
        """Settle ONE reservation without broker final-quantity evidence and
        say why. Same transaction for the bit and its audit row, so a
        settled reservation can never lack the reason that settled it."""
        if not isinstance(reason, str) or not reason.strip():
            raise ValueError('reservation settlement requires a non-empty reason')
        record = dict(intent_id=intent_id, client_id=client_id, order_id=order_id, account=account,
                      reason=reason.strip(), actor=actor, evidence=evidence or {}, settled_at=time.time())
        with self.journal.transaction() as conn:
            conn.execute('UPDATE server_order_reservations SET settled=1 '
                         'WHERE intent_id=? AND client_id=? AND order_id=?', (intent_id, client_id, order_id))
            conn.execute('INSERT INTO server_reservation_settlements '
                         '(intent_id,client_id,order_id,account,reason,actor,evidence,settled_at) '
                         'VALUES (?,?,?,?,?,?,?,?)',
                         (intent_id, client_id, order_id, account, record['reason'], actor,
                          json.dumps(record['evidence'], sort_keys=True, default=str), record['settled_at']))
        return record

    def settlements(self, account: str | None = None) -> list[dict]:
        with self.journal.transaction() as conn:
            if account is None:
                rows = conn.execute('SELECT * FROM server_reservation_settlements ORDER BY settled_at').fetchall()
            else:
                rows = conn.execute('SELECT * FROM server_reservation_settlements WHERE account=? '
                                    'ORDER BY settled_at', (account,)).fetchall()
            result = []
            for row in rows:
                item = dict(row)
                item['evidence'] = json.loads(item['evidence']) if item.get('evidence') else {}
                result.append(item)
            return result
