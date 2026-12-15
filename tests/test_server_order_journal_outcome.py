"""The journal's write of how a request ended cannot fail on a number.

``ServerOrderJournal.finish`` is called AFTER the placement has returned: an
order may already be at the broker. It wrote the outcome with ``json.dumps``
and no fallback, so an outcome that held a value JSON does not know - a numpy
integer, a 32-bit float, a Decimal as ib_async 3 delivers quantities - raised
there, and the request wrapper filed the intent UNKNOWN for an order that was
working (BUG-186: held 100, resize to ``np.int16(60)``: SELL 40 sent, then
'UNKNOWN: ... Object of type int16 is not JSON serializable').

Now a number is written as a plain number and anything else as its text. What
JSON already knows is written exactly as before.
"""
import datetime as dt
import json
from decimal import Decimal

import numpy as np
import pytest

from trader.data.server_order_journal import ServerOrderJournal


@pytest.fixture
def journal(tmp_path):
    made = ServerOrderJournal(str(tmp_path / 'mmr.duckdb'))
    assert made.claim('the-intent', 'checksum', 'DUM000001')
    made.reserve_order('the-intent', 41, 7, conid=100, action='SELL', quantity=40.0, is_exit=True)
    yield made
    made.journal.close()


@pytest.mark.parametrize(('value', 'stored'), [
    (np.int16(60), 60),
    (np.int8(-60), -60),
    (np.int64(2 ** 40), 2 ** 40),
    (np.uint64(2 ** 64 - 1), 2 ** 64 - 1),
    (np.float32(60.0), 60.0),
    (np.float32(0.1), float(np.float32(0.1))),
    (np.float64(60.5), 60.5),
    (Decimal('40'), 40.0),
    (Decimal('0.125'), 0.125),
])
def test_an_outcome_that_holds_a_number_json_does_not_know_is_written_as_a_plain_number(journal, value, stored):
    journal.finish('the-intent', 'SUBMITTED', '', {
        'status': 'SUBMITTED', 'order_ids': [41], 'target_quantity': value, 'nested': {'again': [value]}})

    record = journal.get('the-intent')
    assert record['status'] == 'SUBMITTED' and record['error'] == ''
    assert record['orders'] == [{'orderId': 41, 'clientId': 7}]
    assert record['outcome'] == {
        'status': 'SUBMITTED', 'order_ids': [41], 'target_quantity': stored, 'nested': {'again': [stored]}}
    assert type(record['outcome']['target_quantity']) is type(stored)


def test_a_whole_number_stays_whole_and_a_fraction_stays_a_fraction(journal):
    journal.finish('the-intent', 'SUBMITTED', '', {'whole': np.int16(60), 'fraction': np.float32(60.0)})
    with journal.journal.transaction() as conn:
        text = conn.execute("SELECT outcome FROM server_order_intents WHERE intent_id='the-intent'").fetchone()[0]
    assert text == '{"whole": 60, "fraction": 60.0}'


def test_anything_else_json_does_not_know_is_written_as_its_text(journal):
    when = dt.datetime(2026, 12, 15, 9, 30)
    journal.finish('the-intent', 'SUBMITTED', '', {'when': when, 'what': {1, }, 'flag': np.bool_(True)})
    assert journal.get('the-intent')['outcome'] == {'when': str(when), 'what': '{1}', 'flag': 'True'}


class _Unprintable:
    def __str__(self):
        raise RuntimeError('no text')


def test_a_number_that_cannot_be_read_as_one_and_a_value_with_no_text_are_still_written(journal):
    """The write follows the placement: it has a last resort for each step of
    its own fallback. A signalling NaN refuses float(); it is written as its
    text. A value whose text cannot be made is written as the name of its type."""
    journal.finish('the-intent', 'SUBMITTED', '', {'signalling': Decimal('sNaN'), 'mute': _Unprintable()})
    record = journal.get('the-intent')
    assert record['status'] == 'SUBMITTED'
    assert record['outcome'] == {'signalling': 'sNaN', 'mute': '<_Unprintable>'}


@pytest.mark.parametrize('outcome', [
    {'status': 'SUBMITTED', 'order_ids': [41], 'target_quantity': 60.0, 'protection': 'NO_EXISTING_PROTECTION'},
    {'reduction': {'status': 'SUBMITTED', 'quantity': 100.0, 'order_ids': [41]},
     'opening': {'status': 'REJECTED', 'quantity': 50.0, 'error': 'refused: x'}},
    {'a': None, 'b': True, 'c': 'text', 'd': [1, 2.5, 'x'], 'e': float('inf')},
])
def test_what_json_already_knows_is_written_exactly_as_before(journal, outcome):
    journal.finish('the-intent', 'SUBMITTED', '', outcome)
    with journal.journal.transaction() as conn:
        text = conn.execute("SELECT outcome FROM server_order_intents WHERE intent_id='the-intent'").fetchone()[0]
    assert text == json.dumps(outcome)
    assert journal.get('the-intent')['outcome'] == outcome


def test_no_outcome_is_still_no_outcome(journal):
    journal.finish('the-intent', 'RETRYABLE', 'DEFERRED: wait')
    record = journal.get('the-intent')
    assert (record['status'], record['error'], record['outcome']) == ('RETRYABLE', 'DEFERRED: wait', None)
