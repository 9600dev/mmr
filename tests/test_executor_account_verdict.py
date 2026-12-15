"""Whose the executor's holdings are: every cell of ``account_verdict`` (owner decision 2, BUG-63).

The table is written out here independently of the function: one store against
a stated account in 32 cells (marker x outstanding x what the trader's journal
names), and the two stores combined by the order of the words. The function is
then asked every combination - 5 stated values x 32 x 32 - and must agree.
"""
import itertools

import pytest

from trader.trading.executor_account import (
    BIND, MATCH, MISMATCH, REBIND, UNBOUND, UNREAD, UNREADABLE, account_verdict, readable_account,
    store_account, store_verdict)

HERE, THERE = 'DUM000001', 'U11111111'     # the account the trader states, and another one

NONE_RECORDED = None
JOURNALS = {'none recorded': NONE_RECORDED, 'here': frozenset({HERE}), 'there': frozenset({THERE}),
            'both': frozenset({HERE, THERE})}

# One store, the trader stating HERE. (marker, outstanding, journal) -> the word.
# A marker decides alone; the journal is asked only of an unmarked store that
# holds something outstanding.
ONE_STORE = {
    # marked with the stated account: nothing to do, whatever else is true
    (HERE, False, 'none recorded'): MATCH, (HERE, False, 'here'): MATCH,
    (HERE, False, 'there'): MATCH, (HERE, False, 'both'): MATCH,
    (HERE, True, 'none recorded'): MATCH, (HERE, True, 'here'): MATCH,
    (HERE, True, 'there'): MATCH, (HERE, True, 'both'): MATCH,
    # marked with another account, nothing outstanding: re-bound
    (THERE, False, 'none recorded'): REBIND, (THERE, False, 'here'): REBIND,
    (THERE, False, 'there'): REBIND, (THERE, False, 'both'): REBIND,
    # marked with another account, something outstanding: the executor does not start
    (THERE, True, 'none recorded'): MISMATCH, (THERE, True, 'here'): MISMATCH,
    (THERE, True, 'there'): MISMATCH, (THERE, True, 'both'): MISMATCH,
    # no marker, nothing outstanding: bound silently
    (None, False, 'none recorded'): BIND, (None, False, 'here'): BIND,
    (None, False, 'there'): BIND, (None, False, 'both'): BIND,
    # no marker, something outstanding: bound from the record, never by guess
    (None, True, 'none recorded'): UNBOUND,     # opened before that journal existed
    (None, True, 'here'): BIND,                 # the record names the stated account
    (None, True, 'there'): MISMATCH,            # the record names another: a mismatch at once
    (None, True, 'both'): UNBOUND,              # the record names two
    # a marker that could not be read decides nothing (asked of the whole verdict below)
    (UNREADABLE, False, 'none recorded'): UNREAD, (UNREADABLE, False, 'here'): UNREAD,
    (UNREADABLE, False, 'there'): UNREAD, (UNREADABLE, False, 'both'): UNREAD,
    (UNREADABLE, True, 'none recorded'): UNREAD, (UNREADABLE, True, 'here'): UNREAD,
    (UNREADABLE, True, 'there'): UNREAD, (UNREADABLE, True, 'both'): UNREAD,
}
# The strongest word of the stores is the verdict.
ORDER = (UNREAD, MISMATCH, UNBOUND, REBIND, BIND, MATCH)
CELLS = sorted(ONE_STORE, key=repr)


def test_the_table_has_every_cell():
    assert set(ONE_STORE) == set(itertools.product((None, HERE, THERE, UNREADABLE), (False, True), JOURNALS))


@pytest.mark.parametrize('cell', [cell for cell in CELLS if cell[0] != UNREADABLE], ids=repr)
def test_one_store_against_the_stated_account(cell):
    marker, outstanding, journal = cell
    assert store_verdict(HERE, marker, outstanding, JOURNALS[journal]) == ONE_STORE[cell]
    # ... and alone it is the whole verdict
    assert account_verdict(HERE, (marker,), (outstanding,), (JOURNALS[journal],)) == ONE_STORE[cell]


def test_two_stores_every_combination_and_every_stated_value():
    """5 x 32 x 32 cells. A stated account that is not non-empty text decides
    nothing; otherwise the verdict is the strongest word of the two stores."""
    checked = 0
    for stated in (None, '', HERE, THERE, 5):
        swap = {HERE: THERE, THERE: HERE}
        for first, second in itertools.product(CELLS, repeat=2):
            if stated in (HERE, THERE):
                # The table is written for HERE; stating THERE is the same table with the names swapped.
                words = []
                for marker, outstanding, journal in (first, second):
                    if stated == THERE:
                        marker = swap.get(marker, marker)
                        journal = {'here': 'there', 'there': 'here'}.get(journal, journal)
                    words.append(ONE_STORE[(marker, outstanding, journal)])
                expected = min(words, key=ORDER.index)
            else:
                expected = UNREAD
            got = account_verdict(stated, (first[0], second[0]), (first[1], second[1]),
                                  (JOURNALS[first[2]], JOURNALS[second[2]]))
            assert got == expected, (stated, first, second, got, expected)
            checked += 1
    assert checked == 5 * 32 * 32


def test_a_mismatch_needs_something_outstanding():
    """Flatten on one account, start on the other: markers alone freeze nothing."""
    for markers in itertools.product((None, HERE, THERE), repeat=2):
        assert account_verdict(HERE, markers, (False, False), (None, None)) != MISMATCH


def test_which_account_a_store_belongs_to():
    assert store_account(THERE, True, None) == THERE
    assert store_account(THERE, False, None) == THERE
    assert store_account(None, True, frozenset({THERE})) == THERE          # from the trader's record
    assert store_account(None, True, frozenset({HERE, THERE})) is None     # two accounts: nobody's to say
    assert store_account(None, True, None) is None                          # no record
    assert store_account(None, False, frozenset({THERE})) is None           # nothing outstanding
    assert store_account(UNREADABLE, True, frozenset({THERE})) is None


@pytest.mark.parametrize('stated,answer', [(None, False), ('', False), (5, False), (UNREADABLE, False),
                                           (HERE, True)])
def test_what_counts_as_a_stated_account(stated, answer):
    assert readable_account(stated) is answer


def test_no_stores_is_a_match_and_tuples_of_unequal_length_are_refused():
    import deal
    assert account_verdict(HERE, (), (), ()) == MATCH
    with pytest.raises(deal.PreContractError):
        account_verdict(HERE, (None,), (), ())
