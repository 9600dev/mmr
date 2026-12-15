"""The rebalancer's `status` report and a price that is not a price. (BUG-396)

`plan` sizes with a price only after the planner's check has called it one (``plan._priced``: a number
above zero and below 1e300). `status` used every price as it came. For the sleeve below - 25 AAPL
held, AAPL priced at ib_async's "unset" number (``sys.float_info.max``, 1.797e308: finite and
positive) - the report read::

    AAPL  25 shares  price 1.797e308  value inf        market value $inf

while `plan` for the same sleeve refused as UNPRICEABLE. With NaN the JSON form printed ``NaN``, which
is not JSON.

The rule, one statement per test:

  1. A value the planner would not size with is shown exactly as a MISSING price is: the line is
     there with its shares, it has no price and no value, and the sleeve's market value and its drift
     value are unknown (``None``; "n/a" in the text, ``null`` in the JSON).
  2. `status` and `plan` give one answer to "is this a price": the line has no price exactly when the
     planner refuses the sleeve as unpriceable.
  3. A real price is reported as it was.

`status` is a read-only report: no test here places, proposes or cancels anything, and the fake
gateway raises on every method that could.
"""
from __future__ import annotations

import io
import json
import sys
from decimal import Decimal

import pytest

from rebalance_fakes import TODAY, FakeGateway, journaled, make_doc, write_targets
from trader.rebalance.__main__ import main
from trader.rebalance.plan import NOT_A_PRICE_FROM, PositionLimits, Refusal, make_plan
from trader.rebalance.render import render_status, status_to_dict
from trader.rebalance.status import sleeve_status
from trader.rebalance.targets import load_targets

NAN = float('nan')
INF = float('inf')
UNSET = sys.float_info.max            # ib_async's UNSET_DOUBLE: finite, positive, and not a price

# What the brief names (the unset marker, NaN, an infinity), then what else the planner's check calls
# "not a price": the midpoint of a quote with one unset side, the bound itself, IB's -1 for "none",
# zero, a bool, and text that spells no number.
NOT_A_PRICE = {
    'the unset marker': UNSET,
    'NaN': NAN,
    'infinity': INF,
    'minus infinity': -INF,
    'half the unset marker (a midpoint with one unset side)': UNSET / 2.0,
    'the bound itself': NOT_A_PRICE_FROM,
    "IB's -1": -1.0,
    'zero': 0.0,
    'a bool': True,
    'text that is no number': 'n/a',
}
A_PRICE = {
    'a float': (200.0, 200.0),
    'an int': (200, 200.0),
    'a Decimal, as ib_async 3 holds one': (Decimal('200'), 200.0),
    'just under the bound': (9.99e299, 9.99e299),
    'a cent': (0.01, 0.01),
}


def _sleeve(aapl, msft=400.0) -> FakeGateway:
    """The sleeve holds 25 AAPL (journaled, and IB shows them); MSFT is targeted and not held."""
    return FakeGateway(rows=[journaled('x1', 'AAPL', 25.0)], positions={'AAPL': 25.0},
                       prices={'AAPL': aapl, 'MSFT': msft})


def _status(tmp_path, gateway):
    """Targets: capital $10,000, AAPL 0.5 and MSFT 0.3 (rebalance_fakes.make_doc)."""
    return sleeve_status('s2p', gateway, targets_file=str(write_targets(tmp_path)), today=TODAY)


def _line(status, symbol):
    (line,) = [h for h in status.holdings if h.symbol == symbol]
    return line


# ---------------------------------------------------------------------------
# 1. Not a price: exactly what a missing price shows
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('what', list(NOT_A_PRICE))
def test_a_held_name_whose_price_is_not_a_price_has_no_price_and_no_value(tmp_path, what):
    status = _status(tmp_path, _sleeve(NOT_A_PRICE[what]))
    aapl = _line(status, 'AAPL')
    assert (aapl.shares, aapl.price, aapl.value) == (25, None, None)        # the line is there, and says so
    assert aapl.target_shares == 0 and aapl.drift_shares == 25              # what a missing price shows today
    assert status.market_value is None                                      # unknown: not infinity, not $0
    assert status.gross_drift_value is None
    msft = _line(status, 'MSFT')                                            # the other name is untouched
    assert (msft.shares, msft.price, msft.value, msft.target_shares) == (0, 400.0, 0.0, 7)


@pytest.mark.parametrize('what', list(NOT_A_PRICE))
def test_it_is_reported_exactly_as_a_missing_price_is(tmp_path, what):
    odd, missing = _status(tmp_path, _sleeve(NOT_A_PRICE[what])), _status(tmp_path, _sleeve(None))
    assert status_to_dict(odd) == status_to_dict(missing)
    assert render_status(odd) == render_status(missing)
    assert odd.holdings == missing.holdings


@pytest.mark.parametrize('what', ['the unset marker', 'NaN', 'infinity'])
def test_a_targeted_name_that_is_not_held_has_no_price_and_the_drift_is_unknown(tmp_path, what):
    """Nothing is held of MSFT, so the sleeve's market value is still what its holdings are worth; the
    drift is not: nobody can say what the missing shares cost. (It read $0.00 for the unset marker:
    a target of 0 shares, no drift.)"""
    status = _status(tmp_path, _sleeve(200.0, msft=NOT_A_PRICE[what]))
    msft = _line(status, 'MSFT')
    assert (msft.shares, msft.price, msft.value, msft.target_shares) == (0, None, None, 0)
    assert status.market_value == 5_000.0
    assert status.gross_drift_value is None


def test_one_held_name_without_a_price_leaves_the_whole_market_value_unknown(tmp_path):
    """Two names held, one priced: the market value is not the priced one's value."""
    gateway = FakeGateway(rows=[journaled('x1', 'AAPL', 25.0), journaled('x2', 'MSFT', 7.0)],
                          positions={'AAPL': 25.0, 'MSFT': 7.0}, prices={'AAPL': UNSET, 'MSFT': 400.0})
    status = _status(tmp_path, gateway)
    assert _line(status, 'MSFT').value == 2_800.0 and _line(status, 'AAPL').value is None
    assert status.market_value is None and status.gross_drift_value is None


def test_with_no_targets_file_the_line_has_no_price_and_no_target(tmp_path):
    status = sleeve_status('s2p', _sleeve(UNSET), targets_dir=str(tmp_path / 'none'), today=TODAY)
    (aapl,) = status.holdings
    assert (aapl.symbol, aapl.shares, aapl.price, aapl.value, aapl.target_shares) == ('AAPL', 25, None, None, None)
    assert status.market_value is None and status.gross_drift_value is None


# ---------------------------------------------------------------------------
# ... and what the operator reads
# ---------------------------------------------------------------------------

def _command(tmp_path, gateway, *flags) -> tuple[int, str]:
    out = io.StringIO()
    code = main(['status', 's2p', '--targets-file', str(write_targets(tmp_path)), *flags],
                gateway_factory=lambda: gateway, limits=PositionLimits(), out=out)
    return code, out.getvalue()


@pytest.mark.parametrize('what', ['the unset marker', 'NaN', 'infinity'])
def test_the_text_report_says_n_a_for_the_price_the_value_the_market_value_and_the_drift(tmp_path, what):
    code, said = _command(tmp_path, _sleeve(NOT_A_PRICE[what]))
    assert code == 0
    (aapl,) = [line.split() for line in said.splitlines() if line.split()[:1] == ['AAPL']]
    assert aapl == ['AAPL', '25', 'n/a', 'n/a', '0.5000', '0', '+25']
    assert '  market value n/a' in said.splitlines()
    assert '  gross drift vs targets n/a' in said.splitlines()
    assert 'inf' not in said.lower() and 'nan' not in said.lower() and 'e+308' not in said


@pytest.mark.parametrize('what', ['the unset marker', 'NaN', 'infinity'])
def test_the_json_report_is_json_and_says_null(tmp_path, what):
    code, said = _command(tmp_path, _sleeve(NOT_A_PRICE[what]), '--json')

    def no_constant(name):                   # NaN, Infinity and -Infinity are not JSON; json.dumps writes them
        raise AssertionError(f'the report holds {name}')
    doc = json.loads(said, parse_constant=no_constant)
    assert code == 0 and doc['market_value'] is None and doc['gross_drift_value'] is None
    (aapl,) = [h for h in doc['holdings'] if h['symbol'] == 'AAPL']
    assert aapl == {'symbol': 'AAPL', 'shares': 25, 'price': None, 'value': None, 'target_weight': 0.5,
                    'target_shares': 0, 'drift_shares': 25}


# ---------------------------------------------------------------------------
# 2. One answer to "is this a price", in the report and in the plan
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('what', [*NOT_A_PRICE, *A_PRICE])
def test_the_report_has_no_price_exactly_when_the_planner_refuses_the_sleeve_as_unpriceable(tmp_path, what):
    price = NOT_A_PRICE[what] if what in NOT_A_PRICE else A_PRICE[what][0]
    path = write_targets(tmp_path)
    try:
        make_plan(load_targets(str(path)), _sleeve(price), today=TODAY, limits=PositionLimits())
        refused = False
    except Refusal as refusal:
        assert refusal.code == 'UNPRICEABLE' and 'AAPL' in refusal.message
        refused = True
    assert refused == (what in NOT_A_PRICE)
    assert (_line(_status(tmp_path, _sleeve(price)), 'AAPL').price is None) == refused


# ---------------------------------------------------------------------------
# 3. Control: a real price is reported as it was
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('what', list(A_PRICE))
def test_a_real_price_is_reported_as_a_float_of_the_same_value(tmp_path, what):
    given, read_as = A_PRICE[what]
    aapl = _line(_status(tmp_path, _sleeve(given)), 'AAPL')
    assert aapl.price == read_as and isinstance(aapl.price, float)
    assert aapl.value == 25 * read_as


def test_a_priced_sleeve_reads_as_before(tmp_path):
    status = _status(tmp_path, _sleeve(200.0))
    assert [(h.symbol, h.shares, h.price, h.value, h.target_weight, h.target_shares, h.drift_shares)
            for h in status.holdings] == [('AAPL', 25, 200.0, 5_000.0, 0.5, 25, 0),
                                          ('MSFT', 0, 400.0, 0.0, 0.3, 7, -7)]
    assert status.market_value == 5_000.0 and status.gross_drift_value == 2_800.0
    code, said = _command(tmp_path, _sleeve(200.0))
    assert code == 0 and '  market value $5,000.00' in said.splitlines()
    assert '  gross drift vs targets $2,800.00' in said.splitlines()
    (aapl,) = [line.split() for line in said.splitlines() if line.split()[:1] == ['AAPL']]
    assert aapl == ['AAPL', '25', '200.00', '5,000.00', '0.5000', '25', '+0']


def test_the_report_asks_for_prices_and_places_nothing(tmp_path):
    """A read-only report: the calls it makes on the gateway are reads, before and after."""
    gateway = _sleeve(UNSET)
    _status(tmp_path, gateway)
    assert {name for name, _ in gateway.calls} <= {'proposals_in_group', 'stock_positions', 'sleeve_fills',
                                                   'sleeve_holdings', 'splits_for', 'price', 'execution_evidence'}
    assert gateway.recorded == []
