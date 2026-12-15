"""Whose are the executor's holdings? The account they were written under.

Owner decision 2 (2026-12-13, BUG-63): "account marker checked at every start;
on a mismatch the executor does not start (no opens, strategy exits, stops,
retirement), leaves working orders alone, says whose holdings they are; `mmr
close` stays".

The executor keeps what it holds in two stores (the ``auto_exec_*`` tables of
the trading DuckDB; the intent journal in the SQLite sidecar). Neither named
an account, so a stack started on the same database but pinned to another
account - paper to live on one volume is how the mode is changed - inherited
the holdings: the other account's shares were sold on the strategy's next
SELL, a stop for the inherited quantity was placed there, a cancel for the
first account's stop id was sent there, or the holding was retired on the
evidence of an account it was never in.

Each store now records the account its contents were written under (the
MARKER), and ``account_verdict`` compares the markers with the account the
trader states. It is pure: the executor reads the facts and acts on the word.

``deal.pre`` / ``deal.ensure`` with ``deal.safe`` only: this runs on the
executor's worker, inside the strategy service, before every pass.
"""
from __future__ import annotations

from typing import FrozenSet, Optional, Tuple

import deal

# A marker that could not be READ (the store raised). Not an account: no IB
# account id holds an angle bracket.
UNREADABLE = '<unreadable>'

UNREAD = 'unread'        # the stated account, or a marker, cannot be read: nothing is decided
BIND = 'bind'            # a store with no marker is given the stated account (silently)
MATCH = 'match'          # every store is marked with the stated account
REBIND = 'rebind'        # a marker names another account over NOTHING outstanding: re-bound, with a WARNING
MISMATCH = 'mismatch'    # something outstanding belongs to another account: the executor does not start
UNBOUND = 'unbound'      # unmarked, outstanding, and the trader's journal cannot say whose: not bound
VERDICTS = (UNREAD, BIND, MATCH, REBIND, MISMATCH, UNBOUND)


@deal.safe
@deal.ensure(lambda _: _.result == (isinstance(_.stated, str) and _.stated != '' and _.stated != UNREADABLE))
def readable_account(stated: Optional[str]) -> bool:
    """Is this an account the trader stated? Non-empty text, and not the sentinel."""
    return isinstance(stated, str) and stated != '' and stated != UNREADABLE


@deal.safe
@deal.ensure(lambda _: _.result is None or (isinstance(_.result, str) and _.result != ''))
@deal.ensure(
    lambda _: not (isinstance(_.marker, str) and _.marker != '' and _.marker != UNREADABLE)
    or _.result == _.marker,
    message='a store that is marked belongs to the account its marker names')
def store_account(marker: Optional[str], outstanding: bool,
                  opened_under: Optional[FrozenSet[str]]) -> Optional[str]:
    """The ONE account a store's contents belong to, or None when it cannot be said.

    A marker says it. Without one, a store with something outstanding belongs
    to the account the trader's own order journal names for all of it - when
    that is exactly one account. Anything else (nothing outstanding, an item
    with no record, records naming two accounts, a marker that could not be
    read) is None.
    """
    if marker == UNREADABLE:
        return None
    if isinstance(marker, str) and marker != '':
        return marker
    if outstanding is False or opened_under is None or len(opened_under) != 1:
        return None
    named = tuple(opened_under)[0]
    return named if readable_account(named) else None


@deal.safe
@deal.pre(lambda markers, outstanding, opened_under: len(markers) == len(outstanding) == len(opened_under))
@deal.ensure(
    lambda _: _.result is None or (len(_.result) >= 1 and all(readable_account(named) for named in _.result)),
    message='a record names at least one account, and only accounts')
@deal.ensure(
    lambda _: _.result is None or all(
        opened is not None and all(named in _.result for named in opened)
        for marker, held, opened in zip(_.markers, _.outstanding, _.opened_under)
        if held is not False and not (isinstance(marker, str) and marker != '')),
    message='the record holds every account named for anything outstanding in an unmarked store')
def journal_record(
    markers: Tuple[Optional[str], ...],
    outstanding: Tuple[bool, ...],
    opened_under: Tuple[Optional[FrozenSet[str]], ...],
) -> Optional[FrozenSet[str]]:
    """The accounts the trader's journal names for EVERYTHING outstanding in
    the stores that carry no marker - taken together, not store by store.

    "The opening intents of every outstanding holding and every unfinished
    intent name ONE account" is asked of all of it at once: read per store, a
    holding the journal gives to one account beside a stale intent it gives
    to another was a mismatch on the holding's OWN account, and the markers
    written from it (one account in each store) froze the executor on both
    accounts with no release.

    None when no unmarked store holds anything outstanding, or when some
    item has no record - a record whose account is not readable text (an
    empty one) is no record.
    """
    named: FrozenSet[str] = frozenset()
    asked = False
    for marker, held, opened in zip(markers, outstanding, opened_under):
        if held is False or (isinstance(marker, str) and marker != ''):
            continue
        if opened is None or len(opened) == 0 or not all(readable_account(account) for account in opened):
            return None
        asked = True
        named = named | frozenset(opened)
    return named if asked else None


@deal.safe
@deal.ensure(lambda _: _.result == (
    _.record is not None and len(_.record) == 1 and all(readable_account(named) for named in _.record)
    and _.stated not in _.record))
def names_one_other(stated: str, record: Optional[FrozenSet[str]]) -> bool:
    """The record names exactly ONE account, and it is not the stated one."""
    return (record is not None and len(record) == 1 and all(readable_account(named) for named in record)
            and stated not in record)


@deal.safe
@deal.ensure(lambda _: _.result in (BIND, MATCH, REBIND, MISMATCH, UNBOUND))
def store_verdict(stated: str, marker: Optional[str], outstanding: bool,
                  opened_under: Optional[FrozenSet[str]]) -> str:
    """One store against the stated account (which is readable, as is the marker).

    ``outstanding`` is whether the store holds an OPEN holding or an intent
    that can still produce an order; anything but False counts as "it does".
    ``opened_under`` is what the trader's journal names for an unmarked
    store's outstanding contents - for ``account_verdict`` the record of ALL
    unmarked outstanding state (``journal_record``). A record that names an
    account which is not readable text is no record.
    """
    if isinstance(marker, str) and marker != '':
        if marker == stated:
            return MATCH
        return REBIND if outstanding is False else MISMATCH
    if outstanding is False:
        return BIND
    if (opened_under is None or len(opened_under) != 1
            or not all(readable_account(named) for named in opened_under)):
        return UNBOUND
    return BIND if stated in opened_under else MISMATCH


@deal.safe
@deal.pre(lambda stated, markers, outstanding, opened_under:
          len(markers) == len(outstanding) == len(opened_under))
@deal.ensure(lambda _: _.result in VERDICTS)
@deal.ensure(
    lambda _: (_.result == UNREAD) == (
        not readable_account(_.stated) or any(marker == UNREADABLE for marker in _.markers)),
    message='UNREAD exactly when the stated account is not non-empty text or a marker could not be read')
@deal.ensure(
    lambda _: (_.result == MISMATCH) == (
        readable_account(_.stated) and not any(marker == UNREADABLE for marker in _.markers)
        and any(held is not False and (
            (isinstance(marker, str) and marker != '' and marker != _.stated)
            or (not (isinstance(marker, str) and marker != '') and names_one_other(
                _.stated, journal_record(_.markers, _.outstanding, _.opened_under))))
            for marker, held in zip(_.markers, _.outstanding))),
    message='MISMATCH exactly when some store holds something outstanding under a marker that names another '
            'account or - with no marker - when the journal names exactly one account, another, for '
            'everything outstanding in the unmarked stores together')
@deal.ensure(
    lambda _: _.result != MISMATCH or any(held is not False for held in _.outstanding),
    message='never a mismatch with nothing outstanding: a marker alone freezes nothing')
@deal.ensure(
    lambda _: (_.result == UNBOUND) == (
        readable_account(_.stated) and not any(marker == UNREADABLE for marker in _.markers)
        and not any(held is not False and (
            (isinstance(marker, str) and marker != '' and marker != _.stated)
            or (not (isinstance(marker, str) and marker != '') and names_one_other(
                _.stated, journal_record(_.markers, _.outstanding, _.opened_under))))
            for marker, held in zip(_.markers, _.outstanding))
        and any(held is not False and not (isinstance(marker, str) and marker != '')
                for marker, held in zip(_.markers, _.outstanding))
        and not names_one_other(_.stated, journal_record(_.markers, _.outstanding, _.opened_under))
        and not names_one_other('', journal_record(_.markers, _.outstanding, _.opened_under))),
    message='UNBOUND exactly when nothing is a mismatch and the unmarked stores hold something outstanding '
            'for which - all of it together - the journal has no record, or records naming more than one '
            'account')
@deal.ensure(
    lambda _: _.result != MISMATCH or any(
        held is not False and isinstance(marker, str) and marker != '' and marker != _.stated
        for marker, held in zip(_.markers, _.outstanding)) or not any(
        opened is not None and _.stated in opened
        for marker, held, opened in zip(_.markers, _.outstanding, _.opened_under)
        if held is not False and not (isinstance(marker, str) and marker != '')),
    message='with no marker naming another account, never a mismatch on an account the journal names for '
            'something outstanding: a holding the trader opened under the stated account is not frozen '
            'by a stale intent of another')
@deal.ensure(
    lambda _: _.result != MATCH or all(marker == _.stated for marker in _.markers),
    message='MATCH only when every store is marked with the stated account: nothing is left to write')
def account_verdict(
    stated: Optional[str],
    markers: Tuple[Optional[str], ...],
    outstanding: Tuple[bool, ...],
    opened_under: Tuple[Optional[FrozenSet[str]], ...],
) -> str:
    """The executor's stores against the account the trader states.

    ``stated``           the account of the trader's execution snapshot.
    ``markers[i]``       store i's marker: None (absent), text, or
                         ``UNREADABLE``.
    ``outstanding[i]``   store i holds an OPEN holding or an intent that can
                         still produce an order. A FINISHED intent is not
                         outstanding: every close leaves a cancelled-stop
                         record behind, and counted, "flatten on paper, start
                         on live" would freeze the executor with no holding
                         to name and no release.
    ``opened_under[i]``  for a store with no marker and something outstanding:
                         the accounts the trader's order journal names for it,
                         or None when some item has no record there. The
                         unmarked stores are judged on these TOGETHER
                         (``journal_record``): one account for all of it, or
                         nothing is bound.

    The words, strongest first:

    ``UNREAD``    nothing is decided; the executor behaves as it did before
                  markers existed, for that pass.
    ``MISMATCH``  some store holds something outstanding that belongs to
                  another account. The executor does not start.
    ``UNBOUND``   no mismatch, and some unmarked store's outstanding contents
                  cannot be given an account from the record. No marker is
                  written - a guessed marker would stand, and bound to the
                  wrong account it would freeze the executor on the right one.
    ``REBIND``    a marker names another account over nothing outstanding:
                  the stores are given the stated account, and it is said.
    ``BIND``      an unmarked store is given the stated account, silently
                  (nothing outstanding, or the record names the stated one).
    ``MATCH``     every marker is the stated account.

    On BIND and REBIND the stores to write are those whose marker is not the
    stated account.
    """
    if not isinstance(stated, str) or stated == '' or stated == UNREADABLE:
        return UNREAD
    if any(marker == UNREADABLE for marker in markers):
        return UNREAD
    record = journal_record(markers, outstanding, opened_under)
    each = tuple(store_verdict(stated, marker, held, record) for marker, held in zip(markers, outstanding))
    if MISMATCH in each:
        return MISMATCH
    if UNBOUND in each:
        return UNBOUND
    if REBIND in each:
        return REBIND
    if BIND in each:
        return BIND
    return MATCH
