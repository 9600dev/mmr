"""`mmr protect` on a position that is not a stock.

``mmr protect`` is the operator's command for putting a stop under a position.
For an option, a future or a currency pair it places nothing (BUG-98): the
handler passes no security type, ``MMR.place_protective_order`` assumes
``STK``, rejects the contract ``portfolio()`` cached for that very position
because its type is not ``STK``, tries to resolve the conId as a stock, and
gives up. It fails closed, and nothing says so until a stop is needed.

Before this file ``_handle_protect`` had no executed statement, and the suite
was green with the defect, with its fix, and with the position's conId
ignored. Here:

  * today's refusal is pinned by name (it is what an operator sees);
  * "the stop reaches place_standalone_order on the position's own contract"
    is a strict xfail naming BUG-98;
  * the parts of the path that do work for a non-stock are pinned: the
    wrong-side check, the conId handed over by the CLI, and the SDK itself
    when it IS told the type (which is how the strategy executor calls it).

The wrong-side check is judged against the position's MARK, and a position's
row carries other numbers a handler could take for a price. The book here
keeps them apart: no position cost what it is marked at, and the average cost
is reported the way IB reports it - per share for the stock and per unit for
a pair, but per CONTRACT for an option or a future (the entry price times the
multiplier: 342 for a call bought at 3.42 and marked 5.10, the unit behind
BUG-110). With cost equal to mark in every row - as it was - a handler that
judged a trigger against the average cost whenever the book reports one
passed every test, and with the cost as IB reports it that handler lets
`protect <long call> --stop 50` through although the call trades at 5.10.
The cases named BETWEEN have their trigger between the mark and one of those
other prices, so each reading gives another answer than the mark does; one
property says the same for any trigger, and the boundary - a trigger exactly
AT the mark - is named.
A position that has no mark at all is refused; its cost is not taken instead.

The register's WP-06 covers the handler for stocks; the one stock row here is
the control that shows the harness can place a stop at all.
"""
import contextlib
import io
import json
import math
from unittest.mock import MagicMock

import pandas as pd
import pytest
from hypothesis import given, settings, strategies as st
from ib_async import Contract

from non_stock_harness import definition, sdk_over
from trader import mmr_cli
from trader.common.reactivex import SuccessFail
from trader.data.data_access import PortfolioSummary
from trader.messaging.clientserver import pack, unpack

STOCK = Contract(secType='STK', conId=265598, symbol='AAPL', exchange='NASDAQ', currency='USD', localSymbol='AAPL')
LONG_CALL = Contract(secType='OPT', conId=999, symbol='AAPL', lastTradeDateOrContractMonth='20260320',
                     strike=250.0, right='C', multiplier='100', exchange='CBOE', currency='USD',
                     localSymbol='AAPL  260320C00250000')
SHORT_PUT = Contract(secType='OPT', conId=998, symbol='AAPL', lastTradeDateOrContractMonth='20260320',
                     strike=200.0, right='P', multiplier='100', exchange='CBOE', currency='USD',
                     localSymbol='AAPL  260320P00200000')
FUTURE = Contract(secType='FUT', conId=495512563, symbol='ES', lastTradeDateOrContractMonth='20261218',
                  multiplier='50', exchange='CME', currency='USD', localSymbol='ESZ6')
PAIR = Contract(secType='CASH', conId=12087797, symbol='EUR', exchange='IDEALPRO', currency='GBP',
                localSymbol='EUR.GBP')
SHORT_PAIR = Contract(secType='CASH', conId=12087792, symbol='EUR', exchange='IDEALPRO', currency='USD',
                      localSymbol='EUR.USD')

# name typed, contract, position, mark, a stop on the protective side of the mark, the side that protects
POSITIONS = {
    'stock': ('AAPL', STOCK, 100.0, 250.0, 230.0, 'SELL'),
    'long call': ('AAPL  260320C00250000', LONG_CALL, 3.0, 5.10, 2.0, 'SELL'),
    'short put': ('AAPL  260320P00200000', SHORT_PUT, -2.0, 1.20, 3.0, 'BUY'),
    'future': ('ESZ6', FUTURE, 1.0, 5001.25, 4900.0, 'SELL'),
    'pair': ('EUR.GBP', PAIR, 20_000.0, 0.86, 0.84, 'SELL'),
    'short pair': ('EUR.USD', SHORT_PAIR, -15_000.0, 1.0842, 1.10, 'BUY'),
}
NON_STOCK = ['long call', 'short put', 'future', 'pair', 'short pair']

# The price each position was ENTERED at, in the unit its mark is quoted in.
# None is the mark: the stock, the call and the future have gained, the long
# pair has lost (bought above the mark), the written put has gained (sold
# above the mark) and the short pair has lost (sold below the mark).
ENTRY = {'stock': 187.35, 'long call': 3.42, 'short put': 3.10, 'future': 4950.25, 'pair': 0.8755,
         'short pair': 1.0716}


def multiplier(which) -> float:
    return float(POSITIONS[which][1].multiplier or 1)


def average_cost(which) -> float:
    """What IB reports as the position's average cost: the entry price per
    share for a stock and per unit for a pair - a price, like the mark - but
    per CONTRACT for an option or a future: 342 for the call entered at 3.42,
    247,512.50 for the future entered at 4950.25. That one is not a price in
    the unit a trigger is typed in at all."""
    return ENTRY[which] * multiplier(which)


@pytest.fixture(autouse=True)
def _cli_state(monkeypatch):
    monkeypatch.setattr(mmr_cli, '_json_mode', False)
    monkeypatch.setattr(mmr_cli, '_exit_code', 0)
    monkeypatch.delenv('MMR_ROLE', raising=False)


class _Service:
    """trader_service: the book above, a catalogue that knows only the stock
    as a stock, and an IB that knows every contract as what it is."""

    def __init__(self, marks=None):
        self.stops: list = []
        self.asked: list = []
        # position -> what the book reports as its mark INSTEAD of the one in POSITIONS
        # (IB has none to give: NaN, zero, its -1, nothing at all)
        self.marks = dict(marks or {})

    def get_portfolio_summary(self):
        # contract, position, mark, market value, average cost, unrealized PnL, realized PnL, account, daily PnL
        rows = []
        for which, (_name, contract, position, mark, _stop, _side) in POSITIONS.items():
            mark = self.marks.get(which, mark)
            priced = mark or 0.0                        # no mark, no value
            rows.append(PortfolioSummary(contract, position, mark, position * priced * multiplier(which),
                                         average_cost(which), position * (priced - ENTRY[which]) * multiplier(which),
                                         0.0, 'DU_BOOK', 0.0))
        return unpack(pack(rows))

    def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
        self.asked.append(('local', symbol, sec_type))
        return []

    def resolve_contract(self, contract):
        self.asked.append(('ib', contract.conId or contract.symbol))
        return [definition(conId=known.conId, symbol=known.symbol, secType=known.secType, exchange=known.exchange,
                           currency=known.currency, multiplier=known.multiplier)
                for _name, known, *_ in POSITIONS.values()
                if (contract.conId and known.conId == contract.conId)
                or (not contract.conId and known.symbol == contract.symbol and known.secType == contract.secType)]

    def place_standalone_order(self, **kwargs):
        self.stops.append(kwargs)
        return SuccessFail.success()


def _protect(service, *words):
    args = mmr_cli.build_parser().parse_args(['--json', 'protect', *words])
    assert mmr_cli.dispatch(sdk_over(service), args) is True


def _printed(capsys):
    return json.loads(capsys.readouterr().out.strip().splitlines()[-1])


def test_in_this_book_no_position_cost_what_it_is_marked_at():
    """The fixture, as the handler reads it from the SDK: the average cost is
    a column of every row, it is never the mark, and for the contracts with a
    multiplier it is that many times the entry price."""
    book = sdk_over(_Service()).portfolio().set_index('symbol')
    for which, (name, _contract, _position, mark, _stop, _side) in POSITIONS.items():
        assert book.loc[name, 'mktPrice'] == mark
        assert book.loc[name, 'avgCost'] == average_cost(which) != mark
        assert ENTRY[which] != mark
    assert {which: multiplier(which) for which in POSITIONS} == {
        'stock': 1, 'long call': 100, 'short put': 100, 'future': 50, 'pair': 1, 'short pair': 1}
    assert average_cost('long call') == pytest.approx(342.0) and average_cost('future') == 247_512.5


# --------------------------------------------------------------------------
# The control: a stock
# --------------------------------------------------------------------------

def test_a_stop_under_a_stock_position_reaches_the_server_on_that_position_s_contract(capsys):
    name, contract, position, _mark, stop, side = POSITIONS['stock']
    service = _Service()
    _protect(service, name, '--stop', str(stop))
    placed, = service.stops
    assert placed['contract'].conId == contract.conId
    assert (placed['action'], placed['quantity'], placed['order_type'], placed['aux_price']) == (
        side, abs(position), 'STP', stop)
    assert _printed(capsys)['success'] is True


# --------------------------------------------------------------------------
# A position that is not a stock
# --------------------------------------------------------------------------

@pytest.mark.parametrize('which', NON_STOCK)
def test_today_protect_refuses_a_position_that_is_not_a_stock_and_places_nothing(which, capsys):
    """Pin of what the operator sees today (BUG-98). The position's own
    contract was in the cache with the right conId; only its type disqualified
    it, and the conId is then looked for as a stock."""
    name, contract, _position, _mark, stop, side = POSITIONS[which]
    service = _Service()
    _protect(service, name, '--stop', str(stop), '--action', side)

    assert service.stops == []
    said = _printed(capsys)
    assert said['success'] is False and said['order_id'] is None
    assert f'Could not resolve symbol {name}' in said['message']
    assert f"No exact contract for {contract.conId} with sec_type='STK'" in said['message']
    assert mmr_cli._exit_code == 1


@pytest.mark.xfail(strict=True, reason='BUG-98: `mmr protect` cannot place a stop on an option, future or forex '
                                       'position - the cached contract is rejected for not being a stock')
@pytest.mark.parametrize('which', NON_STOCK)
def test_a_stop_for_a_non_stock_position_reaches_the_server_on_that_position_s_contract(which, capsys):
    name, contract, position, _mark, stop, side = POSITIONS[which]
    service = _Service()
    _protect(service, name, '--stop', str(stop), '--action', side)

    placed, = service.stops
    sent = placed['contract']
    assert (sent.conId, sent.secType, sent.currency, sent.multiplier) == (
        contract.conId, contract.secType, contract.currency, contract.multiplier)
    assert (placed['action'], placed['quantity'], placed['order_type'], placed['aux_price']) == (
        side, abs(position), 'STP', stop)
    assert _printed(capsys)['success'] is True


@pytest.mark.parametrize('which', NON_STOCK)
def test_a_stop_on_the_wrong_side_of_a_non_stock_s_mark_is_refused_before_anything_is_asked(which, capsys):
    """The first half of the handler does work for every instrument: the
    position's own mark decides whether a trigger would fire at once."""
    name, _contract, _position, mark, _stop, side = POSITIONS[which]
    wrong = mark * 1.5 if side == 'SELL' else mark * 0.5
    service = _Service()
    _protect(service, name, '--stop', str(wrong), '--action', side)
    assert service.stops == [] and service.asked == []
    said = _printed(capsys)
    assert said['success'] is False and 'refused' in said['message'] and 'it would trigger immediately' in said['message']


# --------------------------------------------------------------------------
# Which price decides: the mark, and nothing else the position's row carries
# --------------------------------------------------------------------------

REFUSED, PASSED_ON = 'refused: it would fire at once', 'passed on to the SDK'


def _fires_at_once(side, flag, trigger, price) -> bool:
    """The rule, written out: a stop that protects a long is a SELL stop and
    triggers at or above the price it is judged against, one that protects a
    short is a BUY stop and triggers at or below it; a take-profit is a limit
    order and fills on the opposite side."""
    if flag == '--stop':
        return trigger >= price if side == 'SELL' else trigger <= price
    return trigger <= price if side == 'SELL' else trigger >= price


def _protect_and_read(service, *words):
    """Run `mmr --json protect <words>`; return the JSON document it printed."""
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        _protect(service, *words)
    return json.loads(out.getvalue().strip().splitlines()[-1])


def _judged(which, flag, trigger):
    """What the handler made of `protect <position> <flag> <trigger>` on the
    side that protects the position: REFUSED as a trigger that would fire at
    once, before anything is asked of the service - or PASSED_ON to the SDK,
    which then places the order (the stock) or looks the contract up (for
    everything else that ends in today's refusal, BUG-98, pinned above)."""
    name, _contract, _position, _mark, _stop, side = POSITIONS[which]
    service = _Service()
    said = _protect_and_read(service, name, flag, repr(float(trigger)), '--action', side)
    if said['success'] is False and 'refused' in said['message'] and 'immediately' in said['message']:
        assert service.stops == [] and service.asked == [], 'refused as a wrong-side trigger, and the service was asked'
        return REFUSED, said
    assert service.stops or service.asked, 'neither refused as a wrong-side trigger nor handed to the SDK'
    return PASSED_ON, said


# position, flag, trigger, what the MARK says about it, and the other price of
# the row the trigger was chosen against. Every trigger lies strictly between
# the position's mark and that other price, so judged against the other price
# the answer is the opposite one.
BETWEEN = [
    # On the wrong side of the mark: it fires at once. Against the cost, or the entry, it looks like protection.
    ('long call', '--stop', 50.0, REFUSED, 'cost'),            # 5.10 < 50 < 342: the reproduced case
    ('future', '--stop', 6000.0, REFUSED, 'cost'),             # 5001.25 < 6000 < 247,512.50
    ('pair', '--stop', 0.87, REFUSED, 'cost'),                 # 0.86 < 0.87 < 0.8755: a long that has lost
    ('short pair', '--stop', 1.08, REFUSED, 'cost'),           # 1.0716 < 1.08 < 1.0842: a short that has lost
    ('long call', '--take-profit', 4.0, REFUSED, 'entry'),     # 3.42 < 4 < 5.10
    ('short put', '--take-profit', 3.0, REFUSED, 'cost'),      # 1.20 < 3 < 310
    ('short put', '--take-profit', 2.0, REFUSED, 'entry'),     # 1.20 < 2 < 3.10
    ('future', '--take-profit', 4980.0, REFUSED, 'entry'),     # 4950.25 < 4980 < 5001.25
    ('stock', '--take-profit', 230.0, REFUSED, 'cost'),        # 187.35 < 230 < 250
    # On the protective side of the mark. Against the cost, or the entry, it looks like a trigger that fires.
    ('short put', '--stop', 3.0, PASSED_ON, 'cost'),           # 1.20 < 3 < 310
    ('short put', '--stop', 2.0, PASSED_ON, 'entry'),          # 1.20 < 2 < 3.10
    ('long call', '--stop', 4.0, PASSED_ON, 'entry'),          # 3.42 < 4 < 5.10
    ('future', '--stop', 4980.0, PASSED_ON, 'entry'),          # 4950.25 < 4980 < 5001.25
    ('stock', '--stop', 230.0, PASSED_ON, 'cost'),             # 187.35 < 230 < 250
    ('long call', '--take-profit', 50.0, PASSED_ON, 'cost'),   # 5.10 < 50 < 342
    ('future', '--take-profit', 6000.0, PASSED_ON, 'cost'),    # 5001.25 < 6000 < 247,512.50
    ('pair', '--take-profit', 0.87, PASSED_ON, 'cost'),        # 0.86 < 0.87 < 0.8755
    ('short pair', '--take-profit', 1.08, PASSED_ON, 'cost'),  # 1.0716 < 1.08 < 1.0842
]


@pytest.mark.parametrize('which, flag, trigger, expected, other', BETWEEN,
                         ids=[f'{which} {flag[2:]} {trigger:g}' for which, flag, trigger, _expected, _other in BETWEEN])
def test_a_trigger_between_the_mark_and_what_the_position_cost_is_judged_against_the_mark(
        which, flag, trigger, expected, other):
    _name, _contract, _position, mark, _stop, side = POSITIONS[which]
    other_price = {'cost': average_cost(which), 'entry': ENTRY[which]}[other]
    # the case: the trigger is between the two prices, and they disagree about it
    assert min(mark, other_price) < trigger < max(mark, other_price)
    assert _fires_at_once(side, flag, trigger, mark) is (expected == REFUSED)
    assert _fires_at_once(side, flag, trigger, other_price) is (expected != REFUSED)

    judged, said = _judged(which, flag, trigger)

    assert judged == expected, said['message']
    if expected == REFUSED:
        # the operator is shown the price the trigger was judged against, and it is the market
        assert f'the market ({mark:g})' in said['message']
        assert mmr_cli._exit_code == 1


# The side of the mark on which a trigger is protection, one step away from it.
_PROTECTS = {('SELL', '--stop'): 'below', ('BUY', '--stop'): 'above',
             ('SELL', '--take-profit'): 'above', ('BUY', '--take-profit'): 'below'}


@pytest.mark.parametrize('flag', ['--stop', '--take-profit'])
@pytest.mark.parametrize('which', NON_STOCK)
def test_a_trigger_at_the_mark_is_refused_and_the_next_price_on_the_protective_side_is_not(which, flag):
    """The boundary. AT the market a stop triggers and a limit fills, so the
    mark itself is on the wrong side - for a long and for a short, a stop and
    a take-profit. The nearest price beyond it on the protective side is
    protection; the nearest on the other side is not."""
    _name, _contract, _position, mark, _stop, side = POSITIONS[which]
    below, above = math.nextafter(mark, 0.0), math.nextafter(mark, math.inf)
    protective, wrong = (below, above) if _PROTECTS[side, flag] == 'below' else (above, below)

    assert _judged(which, flag, mark)[0] == REFUSED
    assert _judged(which, flag, wrong)[0] == REFUSED
    assert _judged(which, flag, protective)[0] == PASSED_ON


@settings(max_examples=200, deadline=None)
@given(which=st.sampled_from(sorted(POSITIONS)), flag=st.sampled_from(['--stop', '--take-profit']),
       near=st.sampled_from(['mark', 'entry', 'cost', 'value of one contract']),
       factor=st.one_of(st.just(1.0), st.floats(min_value=0.25, max_value=4.0)))
def test_for_any_trigger_the_mark_alone_says_which_side_it_is_on(which, flag, near, factor):
    """For every position of the book, a stop and a take-profit, and any
    trigger around any price its row can be read as - the mark, the entry
    price, the average cost as IB reports it, the value of one contract - the
    handler refuses exactly the triggers that fire at once against the MARK."""
    _name, _contract, _position, mark, _stop, side = POSITIONS[which]
    trigger = factor * {'mark': mark, 'entry': ENTRY[which], 'cost': average_cost(which),
                        'value of one contract': mark * multiplier(which)}[near]

    judged, said = _judged(which, flag, trigger)

    assert judged == (REFUSED if _fires_at_once(side, flag, trigger, mark) else PASSED_ON), (
        f'{which} marked {mark:g} (entered at {ENTRY[which]:g}, average cost {average_cost(which):g}): '
        f'{side} {flag[2:]} {trigger!r} was {judged} - {said["message"]}')


@pytest.mark.parametrize('no_mark', [float('nan'), 0.0, -1.0, None], ids=['nan', 'zero', 'minus one', 'nothing'])
@pytest.mark.parametrize('flag', ['--stop', '--take-profit'])
@pytest.mark.parametrize('which', NON_STOCK)
def test_a_position_that_has_no_mark_is_not_judged_against_what_it_cost_instead(which, flag, no_mark):
    """With no mark to judge against, the handler refuses and says so - "the
    side cannot be judged, and guessing either way is how the position is
    lost or left believing it is protected". The average cost is in the same
    row, and it is not a stand-in: against the 342 the call cost, a SELL stop
    at 2.00 looks like protection wherever the call trades now."""
    name, _contract, _position, _mark, stop, side = POSITIONS[which]
    service = _Service(marks={which: no_mark})

    said = _protect_and_read(service, name, flag, repr(stop), '--action', side)

    assert said['success'] is False and 'no current market price' in said['message']
    assert service.stops == [] and service.asked == []
    assert mmr_cli._exit_code == 1


def test_a_name_that_is_no_position_places_nothing(capsys):
    service = _Service()
    _protect(service, 'EUR', '--stop', '0.84')          # the pair's row is EUR.GBP; `EUR` names nothing held
    assert service.stops == []
    assert 'no open position found' in _printed(capsys)['message']


# --------------------------------------------------------------------------
# What the CLI hands the SDK
# --------------------------------------------------------------------------

@pytest.mark.parametrize('which', sorted(POSITIONS))
def test_the_cli_hands_over_the_position_s_conid_size_and_currency(which):
    name, contract, position, mark, stop, side = POSITIONS[which]
    sdk = MagicMock()
    sdk.check_ib_upstream.return_value = None
    # the columns MMR.portfolio() gives a handler to choose from: the cost is among them, and it is not the mark
    sdk.portfolio.return_value = pd.DataFrame([
        dict(symbol=row_name, conId=row_contract.conId, position=row_position, mktPrice=row_mark,
             avgCost=average_cost(row), marketValue=row_position * row_mark * multiplier(row),
             currency=row_contract.currency)
        for row, (row_name, row_contract, row_position, row_mark, _stop, _side) in POSITIONS.items()])
    sdk.place_protective_order.return_value = SuccessFail.success()

    args = mmr_cli.build_parser().parse_args(['--json', 'protect', name, '--stop', str(stop), '--action', side])
    mmr_cli.dispatch(sdk, args)

    sdk.place_protective_order.assert_called_once_with(
        symbol=name, action=side, quantity=abs(position), order_type='STP', aux_price=stop, limit_price=0.0,
        trailing_percent=0.0, tif='GTC', exchange='', currency=contract.currency, con_id=contract.conId)


# --------------------------------------------------------------------------
# The SDK, when it is told the type
# --------------------------------------------------------------------------

@pytest.mark.parametrize('which', NON_STOCK)
def test_told_the_type_the_sdk_places_the_stop_on_the_cached_contract_without_resolving(which):
    """How the strategy executor calls it: security type, venue and currency
    from the catalogue row, and the conId."""
    name, contract, position, _mark, stop, side = POSITIONS[which]
    service = _Service()
    sdk = sdk_over(service)
    sdk.portfolio()

    result = sdk.place_protective_order(symbol=name, action=side, quantity=abs(position), order_type='STP',
                                        aux_price=stop, sec_type=contract.secType, currency=contract.currency,
                                        con_id=contract.conId, order_ref='orb_test')

    assert result.is_success(), result.error
    placed, = service.stops
    assert (placed['contract'].conId, placed['contract'].secType, placed['contract'].multiplier) == (
        contract.conId, contract.secType, contract.multiplier)
    assert (placed['action'], placed['quantity'], placed['aux_price'], placed['order_ref']) == (
        side, abs(position), stop, 'orb_test')
    assert service.asked == []


def test_with_no_cached_contract_the_position_s_conid_is_resolved_not_its_symbol():
    """Two contract months of one future share a symbol. The stop is for the
    month whose conId was given - never for whichever month the symbol
    happens to resolve to."""
    held = dict(conId=501, symbol='ES', secType='FUT', exchange='CME', currency='USD', multiplier='50')
    other = dict(conId=500, symbol='ES', secType='FUT', exchange='CME', currency='USD', multiplier='50')

    class _TwoMonths(_Service):
        def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
            self.asked.append(('local', symbol, sec_type))
            if symbol == 501:
                return [definition(**held)]
            if symbol == 'ES':
                return [definition(**other)]            # the one local row for the ticker: the other month
            return []

    service = _TwoMonths()
    result = sdk_over(service).place_protective_order(
        symbol='ES', action='SELL', quantity=1, order_type='STP', aux_price=4900.0, sec_type='FUT', con_id=501)

    assert result.is_success(), result.error
    placed, = service.stops
    assert placed['contract'].conId == 501
    assert ('local', 'ES', 'FUT') not in service.asked
