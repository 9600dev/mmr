"""The deal contract on ``sdk_gateway.price_from_snapshot``: what it says, that it is live, that it bites.

The contract states what is true of the function TODAY, in terms of ``sdk_gateway._price`` (a finite
number above zero that is not ib_async's unset sentinel):

    the result is None or above zero;  no snapshot, no price;
    a last trade that is a price IS the price;  a snapshot that holds a price is never refused.

CrossHair runs it (``scripts/crosshair_check.py``) and comes back clean, but that says little here: the
argument is a ``Mapping[str, Any]``, and within its budget CrossHair explores snapshots of ONE key. It
finds a one-key counterexample in seconds and does not find "the close returned although there is a
last trade", which needs two. So the clauses are exercised directly below - each against the answer a
wrong implementation would give - and the function is called under contract on every snapshot the
property tests generate, the unset sentinel included (``tests/test_rebalance_price_source.py``).
"""
from __future__ import annotations

import math
import sys

import deal
import pytest
from deal import introspection
from hypothesis import given, settings, strategies as st

from trader.rebalance.sdk_gateway import price_from_snapshot

NAN = float('nan')
UNSET = sys.float_info.max

POSITIVE = 'a price is never zero, negative or NaN'
NO_SNAPSHOT = 'no snapshot, no price'
LAST_WINS = 'a last trade that is a price IS the price, whatever the quote and the close say'
NEVER_REFUSED = 'a snapshot that holds a price is never refused'


def _clauses() -> dict:
    return {contract.message: contract for contract in introspection.get_contracts(price_from_snapshot)
            if isinstance(contract, introspection.Ensure)}


def test_the_function_carries_four_postconditions_and_nothing_that_patches_the_process():
    """No ``deal.has()``: at runtime that marker replaces standard output, standard error and the socket
    class for the WHOLE process while the function runs, so a log line or a socket in another thread
    raises (tests/invariants/test_contracts_leave_the_process_alone.py). That the function does no I/O
    is read from its source instead."""
    contracts = list(introspection.get_contracts(price_from_snapshot))
    assert set(_clauses()) == {POSITIVE, NO_SNAPSHOT, LAST_WINS, NEVER_REFUSED}
    assert sum(isinstance(contract, introspection.Has) for contract in contracts) == 0
    assert len(contracts) == 4                       # no precondition and no `raises`: no input is refused


def test_a_snapshot_field_that_writes_while_it_is_converted_is_priced_like_any_other(capsys):
    """With the marker, a field whose own conversion to a number wrote to a stream raised
    ``deal.SilentContractError`` where the undecorated function priced it. The contract no longer
    changes what the function answers for any input - and leaves the streams alone."""

    class Converts:
        def __init__(self, noisily: bool):
            self.noisily = noisily

        def __float__(self) -> float:
            if self.noisily:
                print('converting')
            return 101.0

    import socket
    import sys

    before = (socket.socket, sys.stdout, sys.stderr)
    assert price_from_snapshot({'last': Converts(noisily=False), 'close': 90.0}) == 101.0
    assert price_from_snapshot({'last': Converts(noisily=True), 'close': 90.0}) == 101.0
    assert 'converting' in capsys.readouterr().out
    assert (socket.socket, sys.stdout, sys.stderr) == before


ALL_THREE = {'last': 101.0, 'bid': 99.0, 'ask': 100.0, 'close': 90.0}


@pytest.mark.parametrize('snapshot, wrong_answer, clause', [
    (ALL_THREE, 90.0, LAST_WINS),                                   # "previous close first"
    (ALL_THREE, 99.5, LAST_WINS),                                   # "midpoint before last"
    (ALL_THREE, None, LAST_WINS),
    ({'last': 7.0, 'close': 7.5}, 7.5, LAST_WINS),
    ({'last': 5.0}, -1.0, POSITIVE),
    ({'close': 5.0}, 0.0, POSITIVE),
    ({'close': 5.0}, NAN, POSITIVE),
    ({'close': 90.0}, None, NEVER_REFUSED),                         # "no close fallback"
    ({'bid': 99.0, 'ask': 100.0}, None, NEVER_REFUSED),
    ({'bid': 100.0, 'ask': 100.0}, None, NEVER_REFUSED),
    ({'last': 7.0}, None, NEVER_REFUSED),
    ({}, 5.0, NO_SNAPSHOT),
    (None, 5.0, NO_SNAPSHOT),
])
def test_the_answer_a_wrong_implementation_would_give_is_refused_by_the_clause_that_names_it(
        snapshot, wrong_answer, clause):
    with pytest.raises(deal.PostContractError) as refused:
        _clauses()[clause].validate(snapshot, result=wrong_answer)
    assert refused.value.message == clause
    right_answer = price_from_snapshot(snapshot)
    for postcondition in _clauses().values():
        postcondition.validate(snapshot, result=right_answer)


@pytest.mark.parametrize('snapshot, answer', [
    ({'bid': 100.0, 'ask': 99.0}, None),                 # a crossed quote is not a price: refusing is right
    ({'bid': 99.0}, None),
    ({'last': -1.0, 'close': NAN}, None),
    ({'last': UNSET}, None),                             # the documented answer, which the contract admits ...
    ({'last': UNSET}, UNSET),                            # ... as it admits today's (see the function's note)
    ({'bid': UNSET, 'ask': UNSET}, float('inf')),
])
def test_the_contract_does_not_claim_more_than_is_true_today(snapshot, answer):
    for postcondition in _clauses().values():
        postcondition.validate(snapshot, result=answer)


_field = st.one_of(st.floats(allow_nan=True, allow_infinity=True), st.sampled_from([UNSET, -1.0, 0.0, None, 'n/a']),
                   st.floats(min_value=0.01, max_value=1e6), st.integers(-5, 5000))


@settings(max_examples=500, deadline=None)
@given(snapshot=st.dictionaries(st.sampled_from(['last', 'bid', 'ask', 'close', 'volume']), _field, max_size=5))
def test_the_contract_holds_at_run_time_for_every_snapshot_including_the_unset_sentinel(snapshot):
    """Called under contract: a postcondition that did not hold would raise here."""
    price = price_from_snapshot(snapshot)
    assert price is None or (isinstance(price, float) and price > 0 and not math.isnan(price))
