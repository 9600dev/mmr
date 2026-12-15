"""Whose the executor's holdings are: every cell of ``account_verdict`` (owner decision 2, BUG-63).

The table is written out here independently of the function: one store against
a stated account in 40 cells (marker x outstanding x what the trader's journal
names), and the two stores combined by the order of the words. The function is
then asked every combination - 5 stated values x 40 x 40 - and must agree.

Two stores are NOT two tables side by side. What the trader's journal names is
asked of everything outstanding in the unmarked stores TOGETHER ("the opening
intents of every outstanding holding and every unfinished intent name ONE
account"): a holding the journal gives to the stated account beside a stale
intent it gives to another is nobody's to bind - read store by store it was a
mismatch on the holding's own account, with a different marker written into
each store and no release on either account.
"""
import itertools

import pytest

from trader.trading.executor_account import (
    BIND, MATCH, MISMATCH, REBIND, UNBOUND, UNREAD, UNREADABLE, account_verdict, journal_record,
    names_one_other, readable_account, store_account, store_verdict)

HERE, THERE = 'DUM000001', 'U11111111'     # the account the trader states, and another one

NONE_RECORDED = None
JOURNALS = {'none recorded': NONE_RECORDED, 'here': frozenset({HERE}), 'there': frozenset({THERE}),
            'both': frozenset({HERE, THERE}),
            # a record whose account is not readable text is no record (no trader build writes one)
            'no account': frozenset({''})}

# One store, the trader stating HERE. (marker, outstanding, journal) -> the word.
# A marker decides alone; the journal is asked only of an unmarked store that
# holds something outstanding.
ONE_STORE = {
    # marked with the stated account: nothing to do, whatever else is true
    (HERE, False, 'none recorded'): MATCH, (HERE, False, 'here'): MATCH,
    (HERE, False, 'there'): MATCH, (HERE, False, 'both'): MATCH, (HERE, False, 'no account'): MATCH,
    (HERE, True, 'none recorded'): MATCH, (HERE, True, 'here'): MATCH,
    (HERE, True, 'there'): MATCH, (HERE, True, 'both'): MATCH, (HERE, True, 'no account'): MATCH,
    # marked with another account, nothing outstanding: re-bound
    (THERE, False, 'none recorded'): REBIND, (THERE, False, 'here'): REBIND,
    (THERE, False, 'there'): REBIND, (THERE, False, 'both'): REBIND, (THERE, False, 'no account'): REBIND,
    # marked with another account, something outstanding: the executor does not start
    (THERE, True, 'none recorded'): MISMATCH, (THERE, True, 'here'): MISMATCH,
    (THERE, True, 'there'): MISMATCH, (THERE, True, 'both'): MISMATCH, (THERE, True, 'no account'): MISMATCH,
    # no marker, nothing outstanding: bound silently
    (None, False, 'none recorded'): BIND, (None, False, 'here'): BIND,
    (None, False, 'there'): BIND, (None, False, 'both'): BIND, (None, False, 'no account'): BIND,
    # no marker, something outstanding: bound from the record, never by guess
    (None, True, 'none recorded'): UNBOUND,     # opened before that journal existed
    (None, True, 'here'): BIND,                 # the record names the stated account
    (None, True, 'there'): MISMATCH,            # the record names another: a mismatch at once
    (None, True, 'both'): UNBOUND,              # the record names two
    (None, True, 'no account'): UNBOUND,        # a record with no account in it is no record
    # a marker that could not be read decides nothing (asked of the whole verdict below)
    (UNREADABLE, False, 'none recorded'): UNREAD, (UNREADABLE, False, 'here'): UNREAD,
    (UNREADABLE, False, 'there'): UNREAD, (UNREADABLE, False, 'both'): UNREAD,
    (UNREADABLE, False, 'no account'): UNREAD,
    (UNREADABLE, True, 'none recorded'): UNREAD, (UNREADABLE, True, 'here'): UNREAD,
    (UNREADABLE, True, 'there'): UNREAD, (UNREADABLE, True, 'both'): UNREAD,
    (UNREADABLE, True, 'no account'): UNREAD,
}
# The strongest word of the stores is the verdict.
ORDER = (UNREAD, MISMATCH, UNBOUND, REBIND, BIND, MATCH)

# What the journal names for the unmarked stores' outstanding state TOGETHER, from what it
# names for each: no record for any item is no record for the lot; otherwise every account
# named. Written out, pair by pair (it is symmetric).
TOGETHER = {
    frozenset({'none recorded'}): 'none recorded', frozenset({'no account'}): 'none recorded',
    frozenset({'here'}): 'here', frozenset({'there'}): 'there', frozenset({'both'}): 'both',
    frozenset({'none recorded', 'no account'}): 'none recorded',
    frozenset({'none recorded', 'here'}): 'none recorded', frozenset({'none recorded', 'there'}): 'none recorded',
    frozenset({'none recorded', 'both'}): 'none recorded',
    frozenset({'no account', 'here'}): 'none recorded', frozenset({'no account', 'there'}): 'none recorded',
    frozenset({'no account', 'both'}): 'none recorded',
    frozenset({'here', 'there'}): 'both',       # the holding is this account's, the stale intent another's
    frozenset({'here', 'both'}): 'both', frozenset({'there', 'both'}): 'both',
}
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
    """5 x 40 x 40 cells. A stated account that is not non-empty text decides
    nothing; otherwise the verdict is the strongest word of the two stores, each read
    against what the journal names for the unmarked outstanding state of BOTH."""
    checked = 0
    for stated in (None, '', HERE, THERE, 5):
        swap = {HERE: THERE, THERE: HERE}
        for first, second in itertools.product(CELLS, repeat=2):
            if stated in (HERE, THERE):
                # The table is written for HERE; stating THERE is the same table with the names swapped.
                asked = frozenset(journal for marker, outstanding, journal in (first, second)
                                  if marker is None and outstanding)
                words = []
                for marker, outstanding, journal in (first, second):
                    if marker is None and outstanding:
                        journal = TOGETHER[asked]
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
    assert checked == 5 * 40 * 40


def test_the_together_table_has_every_pair():
    assert set(TOGETHER) == ({frozenset({one}) for one in JOURNALS}
                             | {frozenset(pair) for pair in itertools.combinations(JOURNALS, 2)})


@pytest.mark.parametrize('holdings,intents', [('here', 'there'), ('there', 'here')])
def test_unmarked_stores_whose_records_name_two_accounts_between_them_are_nobodys(holdings, intents):
    """The first start after the upgrade: the trader journaled the holding's opening under one
    account and a stale unfinished intent under the other. Read store by store this was a
    MISMATCH on the holding's own account - and the two markers written from it froze the
    executor on both. Together the records name two accounts: not bound, on either account."""
    for stated in (HERE, THERE):
        facts = ((None, None), (True, True), (JOURNALS[holdings], JOURNALS[intents]))
        assert account_verdict(stated, *facts) == UNBOUND
        assert journal_record(*facts) == frozenset({HERE, THERE})
        # ... so neither store is given an account: no marker can be written that names one
        assert store_account(None, True, journal_record(*facts)) is None


@pytest.mark.parametrize('other', ['there', 'both', 'none recorded', 'no account'])
def test_a_holding_the_journal_gives_to_the_stated_account_is_never_frozen_by_an_unmarked_store(other):
    for holdings, intents in ((JOURNALS['here'], JOURNALS[other]), (JOURNALS[other], JOURNALS['here'])):
        assert account_verdict(HERE, (None, None), (True, True), (holdings, intents)) == UNBOUND


def test_a_record_with_no_account_in_it_is_no_record():
    """Damaged or hand-edited data (no trader build writes an empty account): it was read as
    'exactly one other account' - a mismatch whose marker could not be written, naming
    'another account', the same after a restart on the same account."""
    nameless = frozenset({''})
    assert store_verdict(HERE, None, True, nameless) == UNBOUND
    assert account_verdict(HERE, (None, None), (True, False), (nameless, None)) == UNBOUND
    assert account_verdict(HERE, (None, None), (True, True), (nameless, frozenset({THERE}))) == UNBOUND
    assert journal_record((None, None), (True, True), (nameless, frozenset({HERE}))) is None
    assert store_account(None, True, nameless) is None
    assert names_one_other(HERE, nameless) is False


def test_what_the_journal_names_for_the_unmarked_stores_together():
    here, there = frozenset({HERE}), frozenset({THERE})
    assert journal_record((None, None), (True, True), (here, here)) == here
    assert journal_record((None, None), (True, False), (here, there)) == here      # nothing outstanding: not asked
    assert journal_record((THERE, None), (True, True), (there, here)) == here      # a marked store is not asked
    assert journal_record((None, None), (True, True), (here, None)) is None        # one item with no record
    assert journal_record((None, None), (True, True), (here, frozenset())) is None
    assert journal_record((None, None), (False, False), (here, there)) is None     # nothing to ask about
    assert journal_record((HERE, THERE), (True, True), (here, there)) is None
    assert names_one_other(HERE, there) is True and names_one_other(HERE, here) is False
    assert names_one_other(HERE, None) is False and names_one_other(HERE, here | there) is False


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
    assert store_account(None, True, frozenset({UNREADABLE})) is None       # not an account


@pytest.mark.parametrize('stated,answer', [(None, False), ('', False), (5, False), (UNREADABLE, False),
                                           (HERE, True)])
def test_what_counts_as_a_stated_account(stated, answer):
    assert readable_account(stated) is answer


def test_no_stores_is_a_match_and_tuples_of_unequal_length_are_refused():
    import deal
    assert account_verdict(HERE, (), (), ()) == MATCH
    with pytest.raises(deal.PreContractError):
        account_verdict(HERE, (None,), (), ())
