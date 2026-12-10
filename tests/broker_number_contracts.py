"""The broker-number readers' contracts, on wrappers CrossHair can check.

``trader/common/ib_compat.py`` declares its readers over ``Any`` - they are
handed whatever an ib_async object holds. CrossHair cannot say anything about
an ``Any`` argument: run on such a function it reports "no counterexample"
for an implementation that returns the unset sentinel or a NaN (measured
2026-12-10), which is a green tick that checked nothing. And a ``deal``
contract that relates a result to its argument costs 30-40x a call on
functions the history worker calls 120,000 times per chunk.

So the contracts live HERE, on thin typed wrappers that call the real
functions: nothing is added to the production call path, and the argument has
a type CrossHair can enumerate symbolically - every ``None`` / ``bool`` /
``int`` / ``float`` / ``str`` / ``Decimal``, which is what a broker object's
numeric field can hold. ``tests/test_broker_numbers_symbolic.py`` runs
CrossHair over each wrapper and shows that the check has teeth.

Each wrapper carries ONE condition (CrossHair spends its budget per
condition); the clauses of each are spelled out in the function that states
it.

Not a test module.
"""
import math
import sys
from decimal import Decimal
from typing import Optional, Union

import deal

from trader.common import ib_compat

SENTINEL = sys.float_info.max
BrokerValue = Union[None, bool, int, float, str, Decimal]


def _plain_float(value) -> bool:
    return type(value) is float


def _same(a, b) -> bool:
    return a == b or (a != a and b != b)


def _no_number(value) -> bool:
    """What certainly carries no number: None, a bool, the sentinel itself."""
    return value is None or isinstance(value, bool) or value == SENTINEL


def _as_float_holds(value, result) -> bool:
    # a float that is not the sentinel, or None - never a Decimal, an int, text
    if not (result is None or (type(result) is float and result != SENTINEL)):
        return False
    # nothing in, nothing out
    if _no_number(value) and result is not None:
        return False
    # a float other than the sentinel is returned as it is: NaN, the infinities and -max included
    if _plain_float(value) and value != SENTINEL and not _same(result, value):
        return False
    return True


def _num_holds(value, default, result) -> bool:
    # the default (the very object), or a float that is not the sentinel
    if not (result is default or (type(result) is float and result != SENTINEL)):
        return False
    # no number in: the default out
    if _no_number(value) and result is not default:
        return False
    # a float is a VALUE: NaN and infinity are returned, never replaced by the default
    if _plain_float(value) and value != SENTINEL and not _same(result, value):
        return False
    return True


def _num_or_none_holds(value, result) -> bool:
    # None, or a float that is neither NaN nor the sentinel
    if not (result is None or (type(result) is float and not math.isnan(result) and result != SENTINEL)):
        return False
    # None, a bool, the sentinel and NaN are all "no number"
    if (_no_number(value) or (_plain_float(value) and math.isnan(value))) and result is not None:
        return False
    # a float that is a number - infinity included - is returned as it is
    if _plain_float(value) and not math.isnan(value) and value != SENTINEL and result != value:
        return False
    return True


def _is_unset_holds(value, result) -> bool:
    # exactly "num_or_none has no number for it" ...
    if result is not (ib_compat.num_or_none(value) is None):
        return False
    # ... which a NaN, None, a bool and the sentinel all are
    if (_no_number(value) or (_plain_float(value) and math.isnan(value))) and result is not True:
        return False
    return True


def _reported_holds(value, default, result) -> bool:
    # only "nothing reported" (None) takes the default ...
    if value is None:
        return result is default
    # ... any float reported - zero, negative, NaN, infinite, the sentinel - is passed on unchanged
    return type(result) is float and _same(result, value)


@deal.ensure(lambda _: _as_float_holds(_.value, _.result))
def as_float(value: BrokerValue) -> Optional[float]:
    return ib_compat._as_float(value)


@deal.ensure(lambda _: _num_holds(_.value, _.default, _.result))
def num(value: BrokerValue, default: float) -> float:
    return ib_compat.num(value, default)


@deal.ensure(lambda _: _num_or_none_holds(_.value, _.result))
def num_or_none(value: BrokerValue) -> Optional[float]:
    return ib_compat.num_or_none(value)


@deal.ensure(lambda _: _is_unset_holds(_.value, _.result))
def is_unset(value: BrokerValue) -> bool:
    return ib_compat.is_unset(value)


@deal.ensure(lambda _: _reported_holds(_.value, _.default, _.result))
def reported(value: Union[None, float], default: float) -> float:
    return ib_compat.reported(value, default)


CONTRACTS = ('as_float', 'num', 'num_or_none', 'is_unset', 'reported')
