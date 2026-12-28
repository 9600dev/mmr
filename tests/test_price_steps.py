"""An opening whose price is on no step of its exchange is not sent (trader/trading/price_steps.py, trader/listeners/price_schedules.py,
``MMR.approve``, ``mmr propose``). The schedules are IBKR's, read on the paper gateway on 2026-12-28."""
import asyncio
import math
import tempfile
from pathlib import Path
from types import SimpleNamespace

import deal
import pytest
from hypothesis import given, strategies as st
from ib_async import Contract, PriceIncrement

from trader import mmr_cli as cli
from trader.common.reactivex import SuccessFail
from trader.data.proposal_store import ProposalStore
from trader.listeners.price_schedules import PriceSchedules
from trader.sdk import MMR
from trader.trading import price_steps
from trader.trading.price_steps import Between, between, checked_between
from trader.trading.proposal import ExecutionSpec, TradeProposal

SAP = ((0.0, 0.0001), (1.0, 0.0002), (2.0, 0.0005), (5.0, 0.001), (10.0, 0.002), (20.0, 0.005), (50.0, 0.01), (100.0, 0.02), (200.0, 0.05), (500.0, 0.1))
ASX = ((0.0, 0.001), (0.1, 0.005), (2.0, 0.01))
LONDON = ((0.0, 1e-06), (0.5, 0.0002), (1.0, 0.0005), (2.0, 0.001))                       # in pounds; the quote is in pence
TENCENT = ((0.0, 0.001), (100.0, 0.1), (200.0, 0.2), (500.0, 0.5), (1000.0, 1.0))
AUDUSD = ((0.0, 5e-05),)


@pytest.mark.parametrize('steps, price, magnifier, around', [
    (SAP, 196.013, 1, (196.0, 196.02)), (SAP, 186.507, 1, (186.5, 186.52)), (SAP, 196.02, 1, None), (SAP, 199.99, 1, (199.98, 200.0)), (SAP, 200.02, 1, (200.0, 200.05)),
    (SAP, 200.05, 1, None), (ASX, 14.505, 1, (14.5, 14.51)), (ASX, 1.995, 1, None), (ASX, 0.103, 1, (0.1, 0.105)), (ASX, 0.099, 1, None), (LONDON, 126.7, 100, None),
    (LONDON, 126.72, 100, (126.7, 126.75)), (LONDON, 90.123, 100, (90.12, 90.14)), (TENCENT, 603.2, 1, (603.0, 603.5)), (AUDUSD, 0.64935, 1, None), (AUDUSD, 0.649371, 1, (0.64935, 0.6494))])
def test_the_prices_that_an_instrument_has(steps, price, magnifier, around):
    found = checked_between(steps, price, magnifier)
    assert (found and (found.below, found.above)) == around
    if found:                                                                             # what is named instead is a price of it
        assert between(steps, found.below, magnifier) is None and between(steps, found.above, magnifier) is None


def test_a_step_begins_with_the_price_that_the_schedule_names():
    assert [price_steps.step_at(SAP, price) for price in (99.99, 100.0, 199.98, 200.0)] == [0.01, 0.02, 0.02, 0.05]


@pytest.mark.parametrize('steps', [(), ((1.0, 0.0),), ((0.0, math.nan),), ((-1.0, 0.1),), ((500.0, 0.1),)])
def test_without_a_schedule_for_it_nothing_is_said_against_a_price(steps):
    assert between(steps, 196.013) is None


@pytest.mark.parametrize('price', [0.0, -5.0, math.nan, math.inf])
def test_what_is_no_price_is_for_others_to_refuse(price):
    assert between(SAP, price) is None


@given(st.sampled_from([SAP, ASX, TENCENT, AUDUSD]), st.integers(1, 400_000), st.sampled_from([1, 100]))
def test_a_price_that_was_counted_in_steps_is_one(steps, count, magnifier):
    """However the double came about."""
    start, step = steps[count % len(steps)]
    price = (start + count * step) * magnifier
    if price_steps.step_at(steps, price / magnifier) == step:
        assert between(steps, price, magnifier) is None
        assert between(steps, price + 0.4 * step * magnifier, magnifier) is not None


@pytest.mark.parametrize('wrong', [Between(190.0, 190.02, 0.02), Between(196.0, 196.1, 0.02)])
def test_a_clause_that_is_broken_is_named(monkeypatch, wrong):
    monkeypatch.setattr(price_steps, 'between', lambda *_: wrong)
    with pytest.raises(deal.PostContractError):
        checked_between(SAP, 196.013, 1)
    with pytest.raises(deal.PostContractError):
        checked_between(((500.0, 0.1),), 196.013, 1)


# ── what IBKR is asked ──

class Gateway:
    """The two answers of IBKR, by its own names."""

    def __init__(self, steps=SAP, exchanges='SMART,IBIS', rules='26,1874', magnifier=1):
        self.steps, self.exchanges, self.rules, self.magnifier, self.asked, self.client = steps, exchanges, rules, magnifier, [], self

    async def reqContractDetailsAsync(self, contract):
        self.asked.append(contract.conId)
        return [SimpleNamespace(contract=contract, validExchanges=self.exchanges, marketRuleIds=self.rules, priceMagnifier=self.magnifier)] if self.exchanges else []

    def reqMarketRule(self, number):
        self.asked.append(number)

    def _startSingletonRequest(self, _key, send):
        send()
        future = asyncio.get_running_loop().create_future()
        if self.steps is not None:
            future.set_result([PriceIncrement(start, step) for start, step in self.steps])
        return future


SHARE = Contract(conId=14204, symbol='SAP', secType='STK', exchange='IBIS', currency='EUR')


def test_the_schedule_is_the_one_of_the_route_and_is_asked_for_once():
    async def twice():
        gateway, schedules = Gateway(), PriceSchedules()
        return [await schedules.of(gateway, SHARE), await schedules.of(gateway, SHARE)], gateway.asked
    (first, second), asked = asyncio.run(twice())
    assert first == second == {'steps': [list(row) for row in SAP], 'magnifier': 1} and asked == [14204, 1874]


def test_a_share_in_pence_says_so():
    assert asyncio.run(PriceSchedules().of(Gateway(steps=LONDON, magnifier=100), SHARE)) == {'steps': [list(row) for row in LONDON], 'magnifier': 100}


@pytest.mark.parametrize('gateway, why', [
    (Gateway(exchanges=''), 'knows no conId 14204'), (Gateway(exchanges='SMART', rules='26'), 'no price schedule of it for IBIS'), (Gateway(rules='26,'), 'no price schedule'),
    (Gateway(steps=()), 'no usable price schedule'), (Gateway(steps=((0.0, 0.0),)), 'no usable price schedule'), (Gateway(steps=None), 'did not answer'), (None, 'AttributeError')])
def test_what_is_not_told_is_said_and_asked_again(monkeypatch, gateway, why):
    monkeypatch.setattr('trader.listeners.price_schedules.WAIT_S', 0.05)
    schedules = PriceSchedules()
    assert why in asyncio.run(schedules.of(gateway, SHARE))['why'] and not schedules._known


def test_ib_async_still_has_the_request_as_it_is_made_here():
    """It is ib_async's own (its public form gives up after a second, and counts that)."""
    import inspect

    from ib_async import IB
    from ib_async._requests import CompositeKey
    assert 'CompositeKey("marketRule", (marketRuleId,))' in inspect.getsource(IB.reqMarketRuleAsync) and list(inspect.signature(IB._startSingletonRequest).parameters)[:3] == ['self', 'key', 'send']
    assert CompositeKey('marketRule', (26,)) == CompositeKey('marketRule', (26,))


# ── approve ──

@pytest.fixture
def approve(monkeypatch):
    """A proposal for SAP as `propose` leaves it, and its approval; what the trader is asked is noted, and what was sent."""
    with tempfile.TemporaryDirectory() as directory:
        store, sent, asked, noted = ProposalStore(str(Path(directory) / 'mmr.duckdb')), [], [], []

        def run(spec, *, action='BUY', held=0.0, answer=None, again=False):
            class Rpc:
                def rpc(self, return_type=None):
                    return self

                def get_price_steps(self, contract):
                    asked.append(contract.conId)
                    if isinstance(answer, Exception):
                        raise answer
                    return {'steps': [list(row) for row in SAP], 'magnifier': 1} if answer is None else answer

                def place_expressive_order(self, **order):
                    sent.append(order)
                    return SuccessFail.success(obj=[])
            sdk = MMR.__new__(MMR)
            sdk._client, sdk._container, sdk._prop_store = Rpc(), None, store
            monkeypatch.setattr(MMR, '_rpc', property(lambda self: self._client))
            sdk._resolve_contract = lambda *args, **kwargs: SHARE
            sdk._held_quantity = lambda con_id: (noted.append(con_id), held)[1]
            number = store.add(TradeProposal(symbol='SAP', action=action, quantity=5.0, execution=ExecutionSpec(**spec), exchange='IBIS', currency='EUR'))
            if held == 0.0:
                sdk._note_prices_between_steps(number, SHARE, ExecutionSpec(**spec))
            elif held is None or spec:
                store.update_metadata(number, {'prices_between_steps': [[190.55, 190.54, 190.56, 0.02]]})       # it was an opening when it was proposed
            before = len(asked)
            if again:
                store.try_transition(number, 'PENDING', 'APPROVED')
            answer_ = sdk.approve(number, resume=again)
            assert len(asked) == before, 'approve asked the trader for the steps'
            return answer_, store.get(number).status, sent, asked, noted
        yield run


BRACKET = dict(exit_type='BRACKET', take_profit_price=196.013, stop_loss_price=186.507)


def test_the_bracket_of_that_morning_is_not_sent(approve):
    answer, status, sent, asked, _held = approve(BRACKET)
    assert asked == [14204] and sent == [] and status == 'FAILED' and answer.not_submitted is True and not answer.is_success()
    assert '196.013' in answer.error and '196 and 196.02' in answer.error and '186.507' in answer.error and '186.5 and 186.52' in answer.error and 'steps of 0.02' in answer.error


@pytest.mark.parametrize('spec', [dict(order_type='LIMIT', limit_price=190.55), dict(exit_type='STOP_LOSS', stop_loss_price=186.507)])
def test_nor_is_a_limit_or_a_stop_alone(approve, spec):
    assert approve(spec)[1:3] == ('FAILED', [])


@pytest.mark.parametrize('spec, asks', [(dict(), 0), (dict(exit_type='BRACKET', take_profit_price=196.02, stop_loss_price=186.5), 1), (dict(order_type='LIMIT', limit_price=190.6), 1),
                                        (dict(exit_type='TRAILING_STOP', trailing_stop_percent=2.0), 0)])
def test_what_is_on_its_steps_or_states_no_price_goes_out(approve, spec, asks):
    _answer, status, sent, asked, held = approve(spec)
    assert len(sent) == 1 and status == 'EXECUTED' and len(asked) == asks and held == []         # nothing is noted: approve does not even read the position


@pytest.mark.parametrize('action, held', [('SELL', 5.0), ('BUY', -5.0), ('SELL', None), ('BUY', None)])
def test_what_closes_or_may_close_a_position_is_asked_nothing(approve, action, held):
    """As before: IBKR judges its price. Also where it was an opening when it was proposed."""
    _answer, _status, sent, asked, _held = approve(dict(order_type='LIMIT', limit_price=190.55), action=action, held=held)
    assert len(sent) == 1 and asked == []


@pytest.mark.parametrize('answer', [TimeoutError('no'), {'why': 'IBKR did not answer'}, {}, {'steps': [['x', 1]], 'magnifier': 1}, {'steps': [[0.0, 0.02]]}])
def test_what_is_not_known_stops_nothing(approve, answer):
    assert len(approve(BRACKET, answer=answer)[2]) == 1


@pytest.mark.parametrize('noted', ['x', [[1.0]], [['a', 'b', 'c', 'd']], 7, {}])
def test_a_note_that_is_none_stops_nothing(noted):
    """The metadata of a proposal is free text."""
    sdk = MMR.__new__(MMR)
    sdk._held_quantity = lambda _con_id: pytest.fail('the position was read')
    assert sdk._an_opening_at_no_price(SHARE, SimpleNamespace(metadata={'prices_between_steps': noted}, action='BUY', symbol='SAP')) == ''


def test_a_repeat_sends_what_the_first_attempt_sent(approve):
    assert len(approve(BRACKET, again=True)[2]) == 1


# ── what is said ──

def _asked(words, wrong):
    mmr = SimpleNamespace(last_resolved=SimpleNamespace(symbol='SAP', currency='EUR', secType='STK', priceMagnifier=1, sizeIncrement=1.0, minTick=0.0001),
                          prices_ib_refuses=wrong, step_words=MMR.step_words)
    args = cli.build_parser().parse_args(['propose', 'SAP', 'BUY', *words.split()])
    return cli._refused_by_its_lot_or_step(mmr, args, cli._proposed_execution(args, 'LIMIT' if args.limit is not None else 'MARKET'))


def test_a_proposal_names_the_nearest_prices():
    said, = _asked('--market --quantity 5 --bracket 196.013 186.507', {price: between(SAP, price) for price in (196.013, 186.507)})
    assert said == ('IB refuses 196.013 for SAP: its prices go in steps of 0.02 there, and the nearest are 196 and 196.02; '
                    'IB refuses 186.507 for SAP: its prices go in steps of 0.02 there, and the nearest are 186.5 and 186.52')
    assert _asked('--market --quantity 5 --bracket 196.02 186.50', {}) == [] and _asked('--market --quantity 5', None) == []
    assert _asked('--limit 190.12345 --quantity 5', None) == ['the smallest price step of SAP is 0.0001: IB refuses 190.12345']         # no schedule: by the smallest step


def test_a_direct_order_that_ib_refused_is_told_the_nearest_prices():
    mmr = SimpleNamespace(last_resolved=SimpleNamespace(symbol='SAP', minTick=0.0001), prices_between_steps=lambda _listing, prices: {prices[0]: between(SAP, prices[0])}, step_words=MMR.step_words)
    assert 'the nearest are 190.54 and 190.56' in str(cli._price_step_note(mmr, 'SAP', '110 ... minimum price variation ...', 190.55))
    assert cli._price_step_note(mmr, 'SAP', 'order rate limit exceeded', 190.55) is None
