"""``claim_never_sent``: does the trader's journal prove an intent's claim ended with no order sent?

Owner decision 18 (13a): "the snapshot states the proof in its own field".
The trader's half of BUG-85: a claim that ended REJECTED with no reserved order
- a clean refusal whose reply was lost - is the journal's own proof that
nothing was sent, and the one thing a caller could read (``retry_safe``) is
true for a RETRYABLE claim only.

The function has three inputs: whether the durable journal answered, and the
``(status, reserved orders)`` of the intent's row in the durable journal and in
the in-memory one (None for no row). This file is its whole domain, cell by
cell: 2 x 15 x 15 = 450. The expected answer is written out below from the
brief's four rules, not computed by the function under test.
"""
import itertools

import pytest

from trader.trading.submission_outcome import CLAIM_ENDED_UNSENT, CLAIM_STATUSES, claim_never_sent

# The seven statuses a claim can be left in (tests/test_intent_replay_rules.py
# holds the same list for the journals themselves).
STATUSES = ('CLAIMED', 'SUBMITTING', 'SUBMITTED', 'UNKNOWN', 'PARTIAL', 'RETRYABLE', 'REJECTED')
ROWS = [None] + [(status, reserved) for status in STATUSES for reserved in (0, 1)]
CELLS = list(itertools.product((True, False), ROWS, ROWS))


def _row_id(row):
    return 'no-row' if row is None else f'{row[0]}/{row[1]}'


def _stated(durable_read, durable, memory):
    """The brief, rule by rule."""
    if not durable_read:
        return False                                    # rule 2: a journal that could not be read
    if durable is None and memory is None:
        return False                                    # rule 2: no claim at all
    if any(row is not None and row[1] for row in (durable, memory)):
        return False                                    # rule 2: a claim with any reserved order
    answering = memory if memory is not None else durable
    return answering[0] in ('REJECTED', 'RETRYABLE')    # rule 1 (CLAIMED, SUBMITTING, ...: rule 2)


def test_the_module_knows_the_seven_statuses_and_the_two_that_end_unsent():
    assert sorted(CLAIM_STATUSES) == sorted(STATUSES)
    assert sorted(CLAIM_ENDED_UNSENT) == ['REJECTED', 'RETRYABLE']


@pytest.mark.parametrize('durable_read,durable,memory', CELLS, ids=[
    f'{"read" if read else "unreadable"}-durable:{_row_id(durable)}-memory:{_row_id(memory)}'
    for read, durable, memory in CELLS])
def test_every_cell_of_the_domain(durable_read, durable, memory):
    assert claim_never_sent(durable_read, durable, memory) is _stated(durable_read, durable, memory)


def test_exactly_the_stated_cells_are_true():
    """The True cells, listed: 2 statuses with the durable row alone, and 2
    answering in-memory rows beside "no durable row" or any of the 7 durable
    statuses with nothing reserved. 2 + 2 x 8 = 18 of 450."""
    true_cells = {(durable, memory) for read, durable, memory in CELLS if claim_never_sent(read, durable, memory)}
    ended = [('REJECTED', 0), ('RETRYABLE', 0)]
    unreserved_durable = [None] + [(status, 0) for status in STATUSES]
    assert true_cells == ({(row, None) for row in ended}
                          | {(durable, memory) for durable in unreserved_durable for memory in ended})
    assert len(true_cells) == 18
    assert not any(claim_never_sent(False, durable, memory) for _read, durable, memory in CELLS)


# -- the four statements that are never the proof ----------------------------

def test_no_claim_at_all_is_not_the_statement():
    """ "The trader shows nothing for it": the request may still be queued."""
    assert claim_never_sent(True, None, None) is False


@pytest.mark.parametrize('status', ['CLAIMED', 'SUBMITTING'])
def test_a_claim_that_has_not_ended_is_not_the_statement(status):
    assert claim_never_sent(True, (status, 0), None) is False
    assert claim_never_sent(True, None, (status, 0)) is False
    assert claim_never_sent(True, ('REJECTED', 0), (status, 0)) is False, 'the in-memory row answers'


@pytest.mark.parametrize('status', STATUSES)
def test_a_reserved_order_on_either_row_is_never_the_statement(status):
    for ended in ('REJECTED', 'RETRYABLE'):
        assert claim_never_sent(True, (status, 1), (ended, 0)) is False, 'the durable row holds an order'
        assert claim_never_sent(True, (ended, 0), (status, 1)) is False, 'the in-memory row holds an order'
        assert claim_never_sent(True, (ended, 1), None) is False
        assert claim_never_sent(True, None, (ended, 1)) is False


@pytest.mark.parametrize('row', [('REJECTED', 0), ('RETRYABLE', 0)])
def test_an_unreadable_durable_journal_is_never_the_statement(row):
    assert claim_never_sent(False, None, row) is False
    assert claim_never_sent(False, row, None) is False
    assert claim_never_sent(False, row, row) is False


# -- both ended statuses, and what answers -----------------------------------

@pytest.mark.parametrize('status', ['REJECTED', 'RETRYABLE'])
def test_a_claim_that_ended_with_nothing_reserved_is_the_statement(status):
    """REJECTED as much as RETRYABLE: BUG-85 was RETRYABLE only."""
    assert claim_never_sent(True, (status, 0), None) is True
    assert claim_never_sent(True, None, (status, 0)) is True


def test_the_in_memory_row_answers_when_there_is_one():
    assert claim_never_sent(True, ('CLAIMED', 0), ('REJECTED', 0)) is True
    assert claim_never_sent(True, ('REJECTED', 0), ('UNKNOWN', 0)) is False
    assert claim_never_sent(True, ('RETRYABLE', 0), ('SUBMITTED', 0)) is False


# -- outside the table: nothing unheard-of is proof --------------------------

@pytest.mark.parametrize('status', ['', 'rejected', 'Rejected', 'RETRYABLE ', 'FAILED', 'CANCELLED', 'DEFERRED'])
def test_a_status_the_journal_does_not_write_proves_nothing(status):
    assert claim_never_sent(True, (status, 0), None) is False
    assert claim_never_sent(True, None, (status, 0)) is False


@pytest.mark.parametrize('count', [2, 7, -1])
def test_a_count_that_is_not_zero_proves_nothing(count):
    assert claim_never_sent(True, ('REJECTED', count), None) is False
    assert claim_never_sent(True, ('REJECTED', 0), ('RETRYABLE', count)) is False
    assert claim_never_sent(True, ('SUBMITTED', count), ('RETRYABLE', 0)) is False


@pytest.mark.parametrize('read', [None, 0, 1, 'yes', 'True'])
def test_only_a_read_that_is_stated_as_made_counts(read):
    """The affirmation itself (True): a truthy stand-in for it is not one."""
    assert claim_never_sent(read, ('REJECTED', 0), None) is False
