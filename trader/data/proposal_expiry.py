"""Proposal expiry — the age rule for PENDING trade proposals.

A PENDING proposal carries the prices, sizing and reasoning of the moment it was
written. After enough time that context is wrong: a MARKET proposal approved
five weeks late executes at whatever the market is now, sized from a snapshot
that no longer describes the book. So a PENDING proposal has a time-to-live
(``proposal_ttl_hours`` in trader.yaml, default 24h). Past it, the proposal is
moved PENDING -> EXPIRED (an edge the state machine already allows) and can no
longer be approved; re-propose with fresh prices instead.

Only PENDING rows expire. An APPROVED row may already have an order at the
broker (an interrupted approve), so ageing it out would rewrite the audit
trail of something that might have traded; stale APPROVED rows are REPORTED
(``stale_approved``) for an operator to resolve, never changed automatically:
check IB (``mmr orders``, ``mmr reconcile``); with no order at the broker
``mmr reject <id>`` marks the claim FAILED, and a claim whose order was sent
stays APPROVED.

Pure: no I/O. ``ProposalStore.expire_stale`` and the approve path use these.
"""

import datetime as dt
from typing import Any, Mapping, Optional

import deal

DEFAULT_PROPOSAL_TTL_HOURS = 24.0


# What it raises TODAY, by exact type (deal compares types exactly, and turns an
# undeclared one into its own RaisesContractError - an AssertionError with an
# empty message - so a type left out here would CHANGE what a caller sees):
#   ValueError     the documented refusal of a malformed setting;
#   OverflowError  a number too large for a timedelta (>= 2.4e10 hours) or for
#                  a float: still loud, and stated rather than left to be
#                  discovered;
#   TypeError      never for a value a config file, an environment variable or
#                  a CLI flag can hold. It is what a call OUTSIDE the signature
#                  raises: a wrong arity, or a value whose comparison with ''
#                  has no truth value (pandas.NA).
# What no list of types removes: an exception of any OTHER exact type - a
# SUBCLASS of a declared one included - reaches the caller as
# deal.RaisesContractError, with the original chained. Here that takes a value
# whose own method raises it: its __eq__, its __float__ (other than a TypeError
# or a ValueError, which become the documented refusal whatever their
# subclass), or its __repr__ while it is being refused.
#
# The postconditions read the argument only where it is None or an EXACT str,
# int or float (`type(x) is ...`, never isinstance). Checking them then runs no
# method a value could override, so a postcondition cannot turn a call that
# returns into one that raises - which isinstance() did for a float subclass
# whose __float__ disagrees with its ordering (the body decides on
# float(hours); the postcondition compared hours itself), and `hours == ''`
# for a value that answers that question differently the second time.
#
# No @deal.has(): deal enforces it by replacing the process-wide sys.stdout,
# sys.stderr and socket.socket for the duration of every call, and this module
# runs on the trader's executor thread (Trader.sweep_stale_proposals, once per
# PENDING and per APPROVED row) while the event loop logs and talks to IB.
@deal.raises(ValueError, OverflowError, TypeError)
@deal.ensure(
    lambda _: _.result is None or _.result >= dt.timedelta(0),
    message='a TTL is a non-negative duration, or None for "expiry disabled"')
@deal.ensure(
    lambda _: (not (_.hours is None or (type(_.hours) is str and _.hours == ''))
               or _.result == dt.timedelta(hours=DEFAULT_PROPOSAL_TTL_HOURS)),
    message='a missing TTL means the default, never "expiry disabled"')
@deal.ensure(
    lambda _: (not (type(_.hours) is int or type(_.hours) is float)
               or (_.result is None) == (_.hours <= 0)),
    message='a number disables expiry if and only if it is not positive')
def proposal_ttl(hours: Any) -> Optional[dt.timedelta]:
    """Normalise a configured TTL in hours to a timedelta.

    ``None`` / missing -> the default (24h). ``0`` or negative -> expiry
    disabled (returns None). Anything non-numeric raises ValueError: a typo in
    a safety setting must fail loudly, not silently disable the rule.
    """
    if hours is None or hours == '':
        hours = DEFAULT_PROPOSAL_TTL_HOURS
    if isinstance(hours, bool):
        raise ValueError(f'proposal_ttl_hours must be a number of hours, got {hours!r}')
    try:
        value = float(hours)
    except (TypeError, ValueError):
        raise ValueError(f'proposal_ttl_hours must be a number of hours, got {hours!r}') from None
    if value != value or value in (float('inf'), float('-inf')):
        raise ValueError(f'proposal_ttl_hours must be finite, got {hours!r}')
    if value <= 0:
        return None
    return dt.timedelta(hours=value)


def proposal_ttl_from_config(cfg: Mapping[str, Any]) -> Optional[dt.timedelta]:
    """TTL from a trader.yaml-style mapping (key ``proposal_ttl_hours``)."""
    return proposal_ttl(cfg.get('proposal_ttl_hours', DEFAULT_PROPOSAL_TTL_HOURS))


def _naive(ts: dt.datetime) -> dt.datetime:
    # Proposal timestamps are written with dt.datetime.now() (naive local);
    # compare like with like so a tz-aware "now" can't raise or skew.
    if ts.tzinfo is not None:
        return ts.astimezone().replace(tzinfo=None)
    return ts


# What it raises TODAY, by exact type (see proposal_ttl; no @deal.has() for the
# reason given there):
#   OverflowError / ValueError   the one way the documented argument types can
#                  raise: a tz-AWARE timestamp at the very edge of the
#                  representable range (year 1 or 9999) cannot be moved to
#                  local time by _naive(). The C datetime reports that as
#                  OverflowError, the pure-Python one (PyPy; CrossHair's
#                  symbolic execution) as ValueError;
#   TypeError / AttributeError   never for datetimes and a timedelta. They are
#                  what a call OUTSIDE the signature raises: now=None, a TTL
#                  passed as a number of hours, a wrong arity.
# Declaring the last two has a price: CrossHair no longer reports a TypeError
# from this body, so "a tz-aware instant cannot make the rule raise" (what
# _naive() is for) is held by the Hypothesis properties in tests/invariants/
# test_proposal_expiry_rule.py and tests/test_proposal_expiry_contracts.py and
# by the mutation pass, not symbolically.
# As for proposal_ttl, an exception of any other exact type is replaced by
# deal.RaisesContractError: one an argument's own method raises (the abstract
# datetime.tzinfo() answers utcoffset() with NotImplementedError), or a
# subclass of a declared type (pandas' OutOfBoundsDatetime is a ValueError).
#
# The third postcondition reads the arguments only where they are an EXACT
# datetime / timedelta (`type(x) is ...`) - what the store, the clock and
# proposal_ttl() deliver. For a subclass or a look-alike it says nothing, and
# so cannot disagree with the body or raise: is_expired returns whatever the
# arithmetic of such values returns (an array for a pandas DatetimeIndex, NA
# for a pandas.NA ttl), and a postcondition that compared it again asked for
# the truth value of that array.
@deal.raises(OverflowError, ValueError, TypeError, AttributeError)
@deal.ensure(
    lambda _: _.ttl is not None or _.result is False,
    message='with expiry disabled nothing is expired')
@deal.ensure(
    lambda _: _.ttl is None or _.created_at is not None or _.result is True,
    message='an undatable proposal is expired, never assumed fresh')
@deal.ensure(
    lambda _: (not (type(_.ttl) is dt.timedelta
                    and type(_.created_at) is dt.datetime and type(_.now) is dt.datetime
                    and _.created_at.tzinfo is None and _.now.tzinfo is None)
               or _.result == (_.now - _.created_at > _.ttl)),
    message='expired if and only if STRICTLY older than the TTL')
def is_expired(created_at: Optional[dt.datetime], now: dt.datetime,
               ttl: Optional[dt.timedelta]) -> bool:
    """True iff a proposal created at ``created_at`` is older than ``ttl`` at ``now``.

    Expiry disabled (ttl None) -> never expired. A missing created_at is
    treated as expired: an undatable proposal cannot be shown to be fresh, and
    approving on unknown-age context is exactly what this rule prevents.
    """
    if ttl is None:
        return False
    if created_at is None:
        return True
    return _naive(now) - _naive(created_at) > ttl


def describe_ttl(ttl: Optional[dt.timedelta]) -> str:
    if ttl is None:
        return 'disabled'
    return f'{ttl.total_seconds() / 3600:g}h'
