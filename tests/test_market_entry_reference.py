"""The price a MARKET entry's exit legs are judged against: one function, two doors.

``proposal.market_entry_reference(last, bid, ask)`` answers the last trade
when it is a finite price above zero, else the midpoint of a two-sided quote,
else ``None`` - no judgement. ``MMR.propose`` hands it the fields of its
snapshot (``MMR._reference_price``) and so does the server
(``Trader._marketable_price_and_reference``), so at one quote both refuse the
same legs (BUG-44: until 2026-12 the server judged a MARKET entry's legs
against nothing).

What is stated here:

* the rule, at each boundary: zero, a negative number, IB's -1, NaN, an
  infinity, a boolean, a text and ``None`` are not a price; one side of a
  quote alone is not a price; the last trade wins over the midpoint;
* for ALL quotes, the answer is the one the rule ``MMR._reference_price``
  carried inline before it delegated (kept here as the oracle), so the propose
  door judges exactly what it judged;
* the contract refuses the answer of each wrong body: the marketable side, a
  one-sided "midpoint", the midpoint taken before the last trade, a zero;
* the contract is postconditions only, as the module's other two are
  (``tests/test_proposal_contracts.py``): nothing that patches the process;
* ``MMR._reference_price`` IS this function over a snapshot's three fields.
"""
import math

import deal
import pytest
from hypothesis import given, settings, strategies as st

from trader.sdk import MMR
from trader.trading import proposal
from trader.trading.proposal import market_entry_reference

NAN, INF = float('nan'), float('inf')
MID = (9.96 + 10.02) / 2.0          # of the book every table here uses; the last trade is 10.00


# ---------------------------------------------------------------------------
# the rule, at each boundary
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('last, bid, ask, expected', [
    # the last trade, whatever the book says
    (10.0, 9.96, 10.02, 10.0),
    (10.0, None, None, 10.0),
    (10.0, NAN, NAN, 10.0),
    (10, 9.96, 10.02, 10.0),                    # a whole number is a price
    (5e-324, 9.96, 10.02, 5e-324),              # the smallest price above zero is one
    # no last trade: the midpoint of a two-sided quote
    (None, 9.96, 10.02, MID),
    (NAN, 9.96, 10.02, MID),
    (0, 9.96, 10.02, MID),                      # zero is not a price
    (0.0, 9.96, 10.02, MID),
    (-1, 9.96, 10.02, MID),                     # IB's "none"
    (-1.0, 9.96, 10.02, MID),
    (INF, 9.96, 10.02, MID),
    (-INF, 9.96, 10.02, MID),
    (True, 9.96, 10.02, MID),                   # a boolean is not a number here
    ('10', 9.96, 10.02, MID),                   # nor is a text
    (None, 10, 12, 11.0),
    (None, 10.02, 9.96, MID),                   # a crossed book still has a midpoint
    (None, 10.0, 10.0, 10.0),
    # one side alone, or nothing: no reference
    (None, 9.96, None, None),
    (None, None, 10.02, None),
    (None, 9.96, NAN, None),
    (None, NAN, 10.02, None),
    (None, 9.96, -1, None),
    (None, -1, 10.02, None),
    (None, 9.96, 0, None),
    (None, 0, 10.02, None),
    (None, 9.96, INF, None),
    (None, INF, 10.02, None),
    (None, True, 10.02, None),
    (None, 9.96, '10.02', None),
    (-1, -1, -1, None),
    (NAN, NAN, NAN, None),
    (None, None, None, None),
    (0, 0, 0, None),
])
def test_the_reference_is_the_last_trade_else_the_midpoint_else_nothing(last, bid, ask, expected):
    answer = market_entry_reference(last, bid, ask)
    assert answer == expected and type(answer) is type(expected)


def test_two_sides_whose_sum_is_not_a_number_any_more_have_no_midpoint():
    """Near the largest float the sum of the two sides is infinite. An infinite reference
    would be handed on as a price; there is none."""
    top = 1.7e308
    assert math.isinf(top + top)
    assert market_entry_reference(None, top, top) is None
    assert market_entry_reference(top, top, top) == top                   # a last trade is not added to anything


def test_the_previous_close_is_not_a_parameter():
    """The function cannot be handed a close: what values an order is not what a stop is
    judged against."""
    import inspect
    assert list(inspect.signature(market_entry_reference).parameters) == ['last', 'bid', 'ask']


# ---------------------------------------------------------------------------
# for all quotes: what propose judged against before it delegated
# ---------------------------------------------------------------------------

def _the_rule_propose_carried_inline(snap):
    """``MMR._reference_price`` as it stood before 2026-12 (trader/sdk.py), verbatim."""
    def price(value):
        if (isinstance(value, (int, float)) and not isinstance(value, bool)
                and math.isfinite(value) and value > 0):
            return float(value)
        return None

    if not snap:
        return None
    last = price(snap.get('last'))
    if last is not None:
        return last
    bid, ask = price(snap.get('bid')), price(snap.get('ask'))
    if bid is not None and ask is not None:
        return (bid + ask) / 2.0
    return None


_FIELD = st.one_of(
    st.none(), st.just(NAN), st.just(INF), st.just(-INF), st.just(-1), st.just(-1.0), st.just(0), st.just(0.0),
    st.booleans(), st.just('10'),
    st.integers(min_value=-5, max_value=10_000),
    st.floats(min_value=0.0001, max_value=1e9, allow_nan=False, allow_infinity=False),
    st.floats(allow_nan=True, allow_infinity=True))


@settings(max_examples=2000, deadline=None)
@given(last=_FIELD, bid=_FIELD, ask=_FIELD)
def test_for_all_quotes_the_reference_is_the_one_propose_judged_against(last, bid, ask):
    """Bit for bit - the midpoint is the same sum halved - except where that sum is no longer
    a number (two sides near the largest float), which was handed on as an infinite "price"
    and judged nothing."""
    before = _the_rule_propose_carried_inline({'last': last, 'bid': bid, 'ask': ask})
    answer = market_entry_reference(last, bid, ask)
    if before is not None and math.isinf(before):
        assert answer is None
    else:
        assert answer == before and type(answer) is type(before)


@settings(max_examples=500, deadline=None)
@given(last=_FIELD, bid=_FIELD, ask=_FIELD, missing=st.sets(st.sampled_from(['last', 'bid', 'ask'])))
def test_propose_reads_its_snapshot_through_this_function(last, bid, ask, missing):
    """``MMR._reference_price`` is this function over the snapshot's three fields: a field the
    snapshot does not carry is no price, and no snapshot is no reference."""
    snap = {key: value for key, value in (('last', last), ('bid', bid), ('ask', ask)) if key not in missing}
    snap.update(close=11.0, previous_close=11.0, open=11.0, high=11.0, low=11.0)        # never the market
    assert MMR._reference_price(snap) == market_entry_reference(snap.get('last'), snap.get('bid'), snap.get('ask'))
    assert MMR._reference_price(None) is None and MMR._reference_price({}) is None


def test_propose_reads_it_through_the_module_so_one_function_serves_both_doors(monkeypatch):
    seen = []

    def watched(last, bid, ask):
        seen.append((last, bid, ask))
        return 123.0

    monkeypatch.setattr(proposal, 'market_entry_reference', watched)
    assert MMR._reference_price({'last': 10.0, 'bid': 9.96, 'ask': 10.02, 'close': 11.0}) == 123.0
    assert seen == [(10.0, 9.96, 10.02)]


# ---------------------------------------------------------------------------
# the contract
# ---------------------------------------------------------------------------

def _refused_by(wrong_answer, last, bid, ask):
    """The messages of the postconditions that refuse ``wrong_answer`` for this quote."""
    messages = []
    for contract in deal.introspection.get_contracts(market_entry_reference):
        try:
            contract.validate(last, bid, ask, result=wrong_answer)
        except deal.PostContractError:
            messages.append(contract.message)
    return messages


def test_the_contract_is_postconditions_only():
    kinds = [type(contract).__name__ for contract in deal.introspection.get_contracts(market_entry_reference)]
    assert kinds == ['Ensure'] * 5, kinds
    assert all(contract.message for contract in deal.introspection.get_contracts(market_entry_reference))


@pytest.mark.parametrize('wrong_body, quote, wrong_answer, said', [
    ('the marketable side instead of the last trade', (10.0, 9.96, 10.02), 10.02, 'the last trade is a price'),
    ('the midpoint before the last trade', (10.0, 9.96, 10.02), MID, 'the last trade is a price'),
    ('no reference although there is a last trade', (10.0, 9.96, 10.02), None, 'the last trade is a price'),
    ('one side of the book taken for the market', (None, 9.96, None), 9.96, 'one side alone is not a price'),
    ('the ask alone taken for the market', (NAN, -1, 10.02), 10.02, 'one side alone is not a price'),
    ('the previous close when there is nothing else', (None, None, None), 10.0, 'one side alone is not a price'),
    ('half of one side', (None, 9.96, None), 4.98, 'one side alone is not a price'),
    ('the ask of a two-sided quote, not its midpoint', (None, 9.96, 10.02), 10.02, 'is its midpoint'),
    ('the bid of a two-sided quote, not its midpoint', (None, 9.96, 10.02), 9.96, 'is its midpoint'),
    ('a price beside the book', (None, 9.96, 10.02), 10.03, 'is its midpoint'),
    ('no midpoint for a two-sided quote', (None, 9.96, 10.02), None, 'has a midpoint'),
    ('zero for "no price"', (None, None, None), 0.0, 'a finite price above zero'),
    ("the broker's -1 handed on", (-1, -1, -1), -1.0, 'a finite price above zero'),
    ('an infinite midpoint handed on', (None, 1.7e308, 1.7e308), INF, 'a finite price above zero'),
    ('a NaN handed on', (NAN, NAN, NAN), NAN, 'a finite price above zero'),
    ('a whole number, not a float', (10, 9.96, 10.02), 10, 'a finite price above zero'),
])
def test_the_contract_refuses_the_answer_of_each_wrong_body(wrong_body, quote, wrong_answer, said):
    refusals = _refused_by(wrong_answer, *quote)
    assert any(said in message for message in refusals), (wrong_body, refusals)
    # ... and has nothing against the right answer for the same quote
    assert _refused_by(market_entry_reference(*quote), *quote) == []


def test_a_postcondition_is_evaluated_when_the_function_is_called(monkeypatch):
    """The contract runs: with the vocabulary turned round the right answer is refused."""
    monkeypatch.setattr(proposal, '_quote_last', lambda _: 123.0)
    with pytest.raises(deal.PostContractError):
        market_entry_reference(10.0, 9.96, 10.02)


def test_a_last_trade_is_answered_without_reading_the_book():
    """Neither the body nor a postcondition compares a side of the book when the last trade
    is a price: a contract cannot raise where the function did not."""
    class NeverRead(float):
        def __gt__(self, other):
            raise AssertionError('the book was read')
        __lt__ = __ge__ = __le__ = __gt__

    assert market_entry_reference(10.0, NeverRead(9.96), NeverRead(10.02)) == 10.0
