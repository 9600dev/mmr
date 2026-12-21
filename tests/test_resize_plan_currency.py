"""`resize-positions`: the bound is in the account's base currency, so is the book.

``--max-bound 500000`` on a CAD account means 500,000 CAD. Positions are
reported in their own currencies; ``MMR.compute_resize_plan`` converts each one
to base before it compares the book with the bound and derives the scale
factor every position is trimmed by. Skip that step - or let the deltas read
the unconverted values - and a book of US and Australian names is scaled by
the wrong total: it ends above the bound the operator asked for, or is trimmed
further than asked.

No test called the real ``compute_resize_plan`` before this file (register
G55, S05-D72): the plan without the conversion, and the deltas ignoring the
converted value, both passed every test that reaches them.

The book here is not unit: four currencies at rates 1.40, 0.90 and 0.0095 to a
CAD base, a short, and an option whose contract is 100 shares.
"""
import json

import pytest
from hypothesis import assume, given, settings, strategies as st

from command_harness import (AMD, AMD_CALL, BASE_CURRENCY, BHP_ADR, BHP_ASX, FX_RATES, LISTINGS, SHOP, TOYOTA,
                             Desk, Holding, a_wide_screen, no_role_and_no_key, run_cli, sdk_over)


@pytest.fixture(autouse=True)
def _an_operators_shell():
    with no_role_and_no_key():
        yield


def _book():
    """4,700 CAD of exposure, a quarter of it in each of four different shapes."""
    return Desk(holdings=[
        Holding(AMD, 100, 10.0),            #  1,000 USD            -> 1,400 CAD
        Holding(SHOP, -100, 10.0),          # -1,000 CAD (a short)  -> 1,000 CAD of exposure
        Holding(BHP_ASX, 200, 5.0),         #  1,000 AUD            ->   900 CAD
        Holding(AMD_CALL, 2, 5.0),          #  2 x 100 x 5 USD      -> 1,400 CAD
    ])


def _base_value(holding, quantity, rates=FX_RATES):
    """Exposure of ``quantity`` of a holding in base currency, computed here from the book."""
    multiplier = float(holding.listing.multiplier or 1)
    return abs(quantity) * holding.price * multiplier * rates[holding.listing.currency]


def _targets(desk, plan):
    """conId -> quantity after the plan (a position with no adjustment keeps its size)."""
    after = {holding.listing.con_id: holding.position for holding in desk.holdings}
    for adjustment in plan['adjustments']:
        after[adjustment['conId']] = adjustment['target_qty']
    return after


def _resized_value(desk, plan, rates=FX_RATES):
    after = _targets(desk, plan)
    return sum(_base_value(holding, after[holding.listing.con_id], rates) for holding in desk.holdings)


class TestTheBoundIsAppliedToBaseCurrencyValues:

    def test_the_book_is_measured_in_base_currency(self):
        mmr, _ = sdk_over(_book())

        plan = mmr.compute_resize_plan(max_bound=2350.0)

        assert plan['current_total'] == pytest.approx(4700.0)      # 4,000 if nothing were converted
        assert plan['scale_factor'] == pytest.approx(0.5)          # 0.5875 against the unconverted total
        assert plan['target_total'] == pytest.approx(2350.0)

    def test_every_position_is_trimmed_by_the_same_factor_on_its_reducing_side(self):
        desk = _book()
        mmr, _ = sdk_over(desk)

        plan = mmr.compute_resize_plan(max_bound=2350.0)

        assert sorted((a['conId'], a['current_qty'], a['target_qty'], a['action']) for a in plan['adjustments']) == sorted([
            (AMD.con_id, 100, 50, 'SELL'),
            (SHOP.con_id, -100, -50, 'BUY'),            # a short is trimmed by buying
            (BHP_ASX.con_id, 200, 100, 'SELL'),
            (AMD_CALL.con_id, 2, 1, 'SELL'),
        ])
        assert _resized_value(desk, plan) == pytest.approx(2350.0)

    def test_a_book_inside_the_bounds_is_left_alone(self):
        mmr, _ = sdk_over(_book())
        # 4,700 CAD of exposure: inside [4,500, 5,000]. Read unconverted (4,000)
        # it would sit below the lower bound and be grown.
        plan = mmr.compute_resize_plan(max_bound=5000.0, min_bound=4500.0)
        assert plan['adjustments'] == [] and plan['scale_factor'] == 1.0
        assert plan['current_total'] == pytest.approx(4700.0) == plan['target_total']

    def test_a_grow_is_measured_in_base_currency_too(self):
        desk = _book()
        mmr, _ = sdk_over(desk)

        plan = mmr.compute_resize_plan(min_bound=9400.0)

        assert plan['scale_factor'] == pytest.approx(2.0)
        assert _resized_value(desk, plan) == pytest.approx(9400.0)
        assert {a['conId']: a['action'] for a in plan['adjustments']} == {
            AMD.con_id: 'BUY', SHOP.con_id: 'SELL', BHP_ASX.con_id: 'BUY', AMD_CALL.con_id: 'BUY'}

    def test_a_small_rate_counts_for_little_and_a_large_one_for_much(self):
        """1,000,000 JPY is 9,500 CAD; 1,000 USD is 1,400 CAD. Unconverted, the yen
        position would be 99.9% of the book."""
        desk = Desk(holdings=[Holding(TOYOTA, 400, 2500.0), Holding(AMD, 100, 10.0)])
        mmr, _ = sdk_over(desk)

        plan = mmr.compute_resize_plan(max_bound=5450.0)

        assert plan['current_total'] == pytest.approx(10900.0)
        assert plan['scale_factor'] == pytest.approx(0.5)
        assert {a['conId']: a['target_qty'] for a in plan['adjustments']} == {TOYOTA.con_id: 200, AMD.con_id: 50}


class TestARateThatCannotBeUsedPlansNothing:

    @pytest.mark.parametrize('rates', [
        {'CAD': 1.0, 'AUD': 0.9},                               # no USD rate at all
        {'CAD': 1.0, 'USD': 1.4},                               # no AUD rate
        {'CAD': 1.0, 'USD': 0.0, 'AUD': 0.9},                   # a rate of zero
        {'CAD': 1.0, 'USD': -1.4, 'AUD': 0.9},                  # negative
        {'CAD': 1.0, 'USD': float('nan'), 'AUD': 0.9},
        {'CAD': 1.0, 'USD': float('inf'), 'AUD': 0.9},
        {},                                                     # nothing came back
    ])
    def test_the_plan_fails_instead_of_guessing(self, rates):
        desk = _book()
        desk.fx_rates = rates
        mmr, rpc = sdk_over(desk)

        with pytest.raises(ValueError, match='FX'):
            mmr.compute_resize_plan(max_bound=2350.0)

        assert rpc.changes() == []

    def test_rates_that_cannot_be_fetched_fail_the_plan(self):
        desk = _book()

        def unreachable():
            raise TimeoutError('trader_service did not answer')
        desk.get_fx_rates = unreachable
        mmr, _ = sdk_over(desk)

        with pytest.raises(ValueError, match='could not fetch account FX rates'):
            mmr.compute_resize_plan(max_bound=2350.0)

    def test_a_position_value_that_is_not_a_number_fails_the_plan(self):
        desk = _book()
        desk.holdings[0].price = float('nan')               # IB has not marked it yet
        mmr, _ = sdk_over(desk)
        with pytest.raises(ValueError, match='invalid FX valuation'):
            mmr.compute_resize_plan(max_bound=2350.0)

    def test_the_command_line_reports_it_and_sends_nothing(self, capsys):
        desk = _book()
        desk.fx_rates = {'CAD': 1.0}
        mmr, rpc = sdk_over(desk)

        run_cli(mmr, 'resize-positions --max-bound 2350 --yes'.split())

        assert rpc.changes() == []
        reply = json.loads(capsys.readouterr().out)
        assert reply['success'] is False and 'FX rate unavailable' in reply['message']


class TestTheCommandLine:

    def test_a_dry_run_shows_the_plan_in_base_currency_and_sends_nothing(self, capsys):
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, 'resize-positions --max-bound 2350 --dry-run'.split())

        reply = json.loads(capsys.readouterr().out)
        assert reply['dry_run'] is True and reply['executed'] is False
        assert reply['current_total'] == pytest.approx(4700.0)
        assert reply['target_total'] == pytest.approx(2350.0)
        assert rpc.changes() == []

    def test_yes_sends_one_resize_per_position_with_its_own_target(self, capsys):
        mmr, rpc = sdk_over(_book())

        run_cli(mmr, 'resize-positions --max-bound 2350 --yes'.split())

        assert json.loads(capsys.readouterr().out)['executed'] is True
        resizes = rpc.sent('resize_position')
        assert {call.con_id: call['target_quantity'] for call in resizes} == {
            AMD.con_id: 50, SHOP.con_id: -50, BHP_ASX.con_id: 100, AMD_CALL.con_id: 1}
        assert rpc.orders() == resizes                      # and nothing else is placed or cancelled
        assert rpc.changes() == resizes

    def test_without_yes_nothing_is_sent(self, capsys):
        mmr, rpc = sdk_over(_book())
        run_cli(mmr, 'resize-positions --max-bound 2350'.split())
        assert rpc.changes() == []
        assert json.loads(capsys.readouterr().out)['success'] is False


# --------------------------------------------------------------------------- for all books

_listing = st.sampled_from([l for l in LISTINGS if l is not BHP_ADR] + [BHP_ADR])
_rates = st.fixed_dictionaries({
    'CAD': st.just(1.0),
    'USD': st.floats(min_value=0.5, max_value=2.0),
    'AUD': st.floats(min_value=0.4, max_value=1.5),
    'JPY': st.floats(min_value=0.004, max_value=0.02),
})


@st.composite
def _books(draw):
    listings = draw(st.lists(_listing, min_size=1, max_size=5, unique=True))
    holdings = []
    for listing in listings:
        size = draw(st.integers(min_value=1, max_value=5000))
        sign = draw(st.sampled_from([1, -1]))
        price = draw(st.floats(min_value=0.5, max_value=2000.0))
        holdings.append(Holding(listing, sign * size, price))
    return holdings


class TestForAllMixedCurrencyBooks:

    @settings(max_examples=200, deadline=None)
    @given(holdings=_books(), rates=_rates, fraction=st.floats(min_value=0.05, max_value=0.95))
    def test_a_trim_lands_on_the_bound_and_never_above_it(self, holdings, rates, fraction):
        """The resized book is worth at most the bound, and falls short of it by
        less than one share (or contract) per position: the plan trims to the
        bound in base currency, not to some other number."""
        desk = Desk(holdings=holdings, fx_rates=rates)
        mmr, _ = sdk_over(desk)
        total = sum(_base_value(h, h.position, rates) for h in holdings)
        bound = total * fraction

        plan = mmr.compute_resize_plan(max_bound=bound)

        assert plan['current_total'] == pytest.approx(total, rel=1e-9)
        resized = _resized_value(desk, plan, rates)
        one_share_each = sum(_base_value(h, 1, rates) for h in holdings)
        assert resized <= bound * (1 + 1e-9)
        assert resized >= bound - one_share_each * (1 + 1e-9)
        after = _targets(desk, plan)
        for holding in holdings:
            target = after[holding.listing.con_id]
            # never grown, never taken through zero
            assert abs(target) <= abs(holding.position) and target * holding.position >= 0
        for adjustment in plan['adjustments']:
            assert adjustment['action'] == ('SELL' if adjustment['current_qty'] > 0 else 'BUY')

    @settings(max_examples=100, deadline=None)
    @given(holdings=_books(), rates=_rates, factor=st.floats(min_value=1.05, max_value=4.0))
    def test_a_grow_never_passes_the_bound_and_never_reduces(self, holdings, rates, factor):
        desk = Desk(holdings=holdings, fx_rates=rates)
        mmr, _ = sdk_over(desk)
        total = sum(_base_value(h, h.position, rates) for h in holdings)
        bound = total * factor

        plan = mmr.compute_resize_plan(min_bound=bound)

        assert _resized_value(desk, plan, rates) <= bound * (1 + 1e-9)
        after = _targets(desk, plan)
        for holding in holdings:
            target = after[holding.listing.con_id]
            assert abs(target) >= abs(holding.position) and target * holding.position > 0

    @settings(max_examples=100, deadline=None)
    @given(holdings=_books(), rates=_rates, missing=st.sampled_from(['USD', 'AUD', 'JPY', 'CAD']))
    def test_a_missing_rate_for_a_held_currency_fails_the_plan(self, holdings, rates, missing):
        assume(any(h.listing.currency == missing for h in holdings))
        desk = Desk(holdings=holdings, fx_rates={k: v for k, v in rates.items() if k != missing})
        mmr, _ = sdk_over(desk)
        with pytest.raises(ValueError, match='FX rate unavailable'):
            mmr.compute_resize_plan(max_bound=1.0)


class TestEveryAmountOfThePlanSaysItsCurrency:
    """The totals and the bound are in the account's base currency; a row's
    values are in its instrument's own. The plan printed both with a `$`
    (docs/AUDIT_ROADMAP.md K2, seen on the paper account, whose base is CAD):
    a header of "$4,700" over rows in USD, CAD, AUD that do not sum to it."""

    def test_the_plan_states_its_base_currency_and_each_rows_own(self):
        mmr, _ = sdk_over(_book())

        plan = mmr.compute_resize_plan(max_bound=2350.0)

        assert plan['base_currency'] == BASE_CURRENCY == 'CAD'
        by_symbol = {(row['symbol'], row['conId']): row['currency'] for row in plan['adjustments']}
        assert set(by_symbol.values()) == {'USD', 'CAD', 'AUD'}
        assert by_symbol[(BHP_ASX.symbol, BHP_ASX.con_id)] == 'AUD'

    def test_a_book_within_its_bounds_still_states_the_base_currency(self):
        mmr, _ = sdk_over(_book())

        plan = mmr.compute_resize_plan(max_bound=1_000_000.0)

        assert plan['adjustments'] == [] and plan['base_currency'] == 'CAD'

    def test_the_screen_names_the_base_currency_and_keeps_the_dollar_sign_for_dollars(self, capsys):
        mmr, _ = sdk_over(_book())

        with a_wide_screen():
            run_cli(mmr, ['resize-positions', '--max-bound', '2350', '--dry-run'], json_mode=False)
        said = ' '.join(capsys.readouterr().out.split())

        assert 'Resize Plan: CAD 4,700 → CAD 2,350' in said
        assert 'Resize Plan: $' not in said
        assert 'AUD 1,000' in said and 'AUD 500' in said             # the Sydney listing, in its own currency
        assert '$1,000' in said                                      # a US row keeps its dollar sign
        assert 'CAD -1,000' in said                                  # the Toronto short: not dollars

    def test_an_amount_whose_currency_is_not_known_gets_no_dollar_sign(self):
        from trader import mmr_cli

        assert mmr_cli._money(1234.4, 'USD') == '$1,234'
        assert mmr_cli._money(1234.4, 'cad') == 'CAD 1,234'
        assert mmr_cli._money(1234.4, None) == '1,234'
        assert mmr_cli._money(1234.4, '', 'base currency') == '1,234 (base currency)'
