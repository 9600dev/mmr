"""A number too large to hold is "cannot be valued", through the real stack (BUG-415).

``order_math.order_notional`` promises ``(notional, evaluable)`` and never an
exception. It caught TypeError and ValueError around its conversions, and
``float(10**400)`` raises OverflowError, so a whole number no double can hold
ended in a contract error (the function is ``deal.safe``). The four
statements about the function are in ``tests/test_order_math.py``. This file
is what that meant, and means now, for an ORDER.

THE AUDIT WRITER. ``TradeExecutioner._log_event`` values every order at the
placement chokepoint from the order's own prices and then the ticker cache
(last, close, ask, bid). With last = 10**400 in the cache - which only a
fake can hold: ib_async's tickers are floats - and an order that names no
price (MARKET):

    before   the valuation raised inside the audit writer. An EXIT went out
             without its submission record and the journal was flagged
             ("DURABILITY DEGRADED: exit audit unavailable"); an OPENING that
             every gate had passed was answered "submission audit
             unavailable; order was not sent".
    now      the candidate is skipped and the next one (the close, 9.50) is
             the price: the record is written, valued, for both.

So one cell changes at the broker, and it is stated here because the unit's
brief does not state it: an opening at the market that the gates pass is
PLACED in that state where the audit writer's failure used to refuse it.
The gates' own valuation never read the unholdable price as a price (it has
skipped such a candidate since it was written) and decides exactly as
before; what is gone is a refusal that came from the record, not from a
gate. Exits are ``tests/test_c20_exits_unchanged.py``: identical.

THE MULTIPLIER READER is the other half of BUG-415 and is NOT built:
``TradeExecutioner._multiplier`` still raises for a multiplier of 10**400. A
landed, passing test requires that raise and the brief does not name it
(``tests/test_unusable_multiplier.py::
test_an_integer_too_large_for_a_float_still_raises``, from D84). The three
statements of that half are below as strict expected failures.

Numbers: CAD account, 1 USD = 1.40 CAD, bid 9.90 / ask 10.10 / close 9.50.
"""
import math

import pytest

from gate_money_fixtures import (
    close_trader, direct_order, money_trader, placed, proposal_path_order, quote, stock, submissions,
)
from trader.trading.executioner import TradeExecutioner

TOO_LARGE = 10 ** 400
USD_IN_CAD = 1.40
PATHS = {'direct': direct_order, 'expressive': proposal_path_order}
HANDED_BACK = ('BUG-415, the multiplier reader: handed back - tests/test_unusable_multiplier.py::'
               'test_an_integer_too_large_for_a_float_still_raises (D84) requires the raise and the '
               'brief of C20 does not name it for revision')


@pytest.fixture
def desk(tmp_path):
    made = []

    def make(**kwargs):
        trader = money_trader(tmp_path / f'desk{len(made)}', **kwargs)
        made.append(trader)
        return trader

    yield make
    for trader in made:
        close_trader(trader)


def _unholdable_last():
    return {100: quote(stock(), bid=9.90, ask=10.10, last=TOO_LARGE, close=9.50)}


def _degraded(caplog):
    return [record.getMessage() for record in caplog.records if 'DURABILITY DEGRADED' in record.getMessage()]


# ---------------------------------------------------------------------------
# The ticker cache holds a price no double can hold
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', list(PATHS))
@pytest.mark.parametrize(('held', 'action', 'quantity'), [
    pytest.param(100, 'SELL', 100, id='close'),
    pytest.param(100, 'SELL', 40, id='partial-close'),
    pytest.param(-100, 'BUY', 100, id='cover'),
])
async def test_an_exit_keeps_its_submission_record_when_a_cached_price_cannot_be_held(
        desk, caplog, path, held, action, quantity):
    """The exit goes out (as it did), and its record is written: valued at
    the next candidate, the close - quantity x 9.50 x 1.40."""
    trader = desk(positions=[(stock(), held)], quotes=_unholdable_last())
    result = await PATHS[path](trader, stock(), action, quantity)
    assert result.is_success(), result.error
    assert placed(trader) == [(action, float(quantity), 'MKT', None)]
    records = submissions(trader)
    assert len(records) == 1
    assert records[0].metadata['exit_class'] is True
    assert records[0].metadata['notional_evaluable'] is True
    assert records[0].metadata['notional'] == pytest.approx(quantity * 9.50 * USD_IN_CAD)
    assert _degraded(caplog) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(('action', 'limit'), [
    pytest.param('BUY', None, id='buy-market'),
    pytest.param('SELL', None, id='short-market'),
])
async def test_an_opening_the_gates_pass_is_placed_with_its_record_in_that_state(desk, action, limit):
    """THE CELL THAT CHANGES AT THE BROKER. Five shares, flat, far inside the
    cap: the gates value it at the side it trades against and pass it, as
    before. The audit writer walks (last, close, ...): it used to fail on
    the unholdable last and the order was answered "submission audit
    unavailable; order was not sent"; now it records 5 x 9.50 x 1.40."""
    trader = desk(quotes=_unholdable_last())
    result = await direct_order(trader, stock(), action, 5, limit)
    assert result.is_success(), result.error
    assert placed(trader) == [(action, 5.0, 'MKT', None)]
    records = submissions(trader)
    assert len(records) == 1 and records[0].metadata['notional_evaluable'] is True
    assert records[0].metadata['notional'] == pytest.approx(5 * 9.50 * USD_IN_CAD)


@pytest.mark.asyncio
async def test_an_opening_over_the_cap_is_still_refused_by_the_gate_in_that_state(desk):
    """The gate, not the record, is what refuses: 800 x 10.10 x 1.40 = 11,312
    against a 10,000 CAD cap. Nothing is sent and nothing is recorded, on
    either tree."""
    trader = desk(quotes=_unholdable_last())
    result = await direct_order(trader, stock(), 'BUY', 800)
    assert not result.is_success()
    assert 'position concentration too high' in result.error
    assert trader.placed == [] and submissions(trader) == []


@pytest.mark.asyncio
async def test_a_priced_order_never_reached_the_unholdable_candidate(desk, caplog):
    """The control: an order with a limit is valued at its limit, first, on
    both trees - 100 x 9.00 x 1.40."""
    trader = desk(positions=[(stock(), 100)], quotes=_unholdable_last())
    result = await direct_order(trader, stock(), 'SELL', 100, 9.00)
    assert result.is_success(), result.error
    records = submissions(trader)
    assert len(records) == 1 and records[0].metadata['notional'] == pytest.approx(100 * 9.00 * USD_IN_CAD)
    assert _degraded(caplog) == []


# ---------------------------------------------------------------------------
# The contract states a multiplier no double can hold: NOT BUILT
# ---------------------------------------------------------------------------

def _stated_too_large():
    contract = stock()
    contract.multiplier = TOO_LARGE
    return contract


@pytest.mark.xfail(strict=True, raises=OverflowError, reason=HANDED_BACK)
def test_the_multiplier_reader_answers_unknown_for_a_number_too_large_to_hold():
    assert math.isnan(TradeExecutioner._multiplier(_stated_too_large()))


@pytest.mark.asyncio
@pytest.mark.parametrize('path', list(PATHS))
async def test_an_exit_on_such_a_contract_goes_out(desk, path):
    """Passing today and after: the exit is sent."""
    contract = _stated_too_large()
    trader = desk(positions=[(contract, 100)])
    result = await PATHS[path](trader, contract, 'SELL', 100, 9.00)
    assert result.is_success(), result.error
    assert placed(trader) == [('SELL', 100.0, 'LMT', 9.00)]


@pytest.mark.xfail(strict=True, reason=HANDED_BACK)
@pytest.mark.asyncio
@pytest.mark.parametrize('path', list(PATHS))
async def test_an_exit_on_such_a_contract_keeps_a_record_marked_not_evaluable(desk, caplog, path):
    contract = _stated_too_large()
    trader = desk(positions=[(contract, 100)])
    result = await PATHS[path](trader, contract, 'SELL', 100, 9.00)
    assert result.is_success(), result.error
    records = submissions(trader)
    assert len(records) == 1
    assert records[0].metadata['notional_evaluable'] is False and records[0].metadata['notional'] == 0.0
    assert _degraded(caplog) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('path', list(PATHS))
async def test_an_opening_buy_limit_on_such_a_contract_is_not_sent(desk, path):
    """Passing today and after: nothing reaches the broker."""
    trader = desk()
    result = await PATHS[path](trader, _stated_too_large(), 'BUY', 5, 9.00)
    assert not result.is_success()
    assert trader.placed == [] and submissions(trader) == []


@pytest.mark.xfail(strict=True, reason=HANDED_BACK)
@pytest.mark.asyncio
@pytest.mark.parametrize('path', list(PATHS))
async def test_the_refusal_of_that_opening_names_the_valuation(desk, path):
    trader = desk()
    result = await PATHS[path](trader, _stated_too_large(), 'BUY', 5, 9.00)
    assert not result.is_success()
    assert 'no price available to value the position' in result.error
    assert 'int too large' not in result.error
