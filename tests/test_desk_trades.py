"""What called LLMs open is held to a limit, and what came of it is kept (trader/triggers/desk_trades.py, through the gate).

An account of 92,000 CAD on 2026-12-27, and two desks that were short of gold and of AUDUSD at once.
"""
import json
import time
from types import SimpleNamespace

import pytest

from trader.triggers import desk_trades, gate
from trader.triggers.desk_trades import Budget, Ledger

GOLD, AUD, NVDA = 765079312, 14433401, 4815747
A_TRADE = 92_000.0 * 0.0025
SAID = ['--confidence', '0.55', '--thesis', 'wrong above the evening range', '--reasoning', 'broke 3628 and held']
GOLD_WORDS = ['--sectype', 'FUT', '--expiration', '2027-02', '--currency', 'USD']


class World:
    """MMR, as the commands of an LLM and the questions of the limit find it."""

    def __init__(self):
        self.now, self.positions, self.orders, self.proposals, self.trades, self.sent, self.broken = 1_798_400_000.0, [], [], {}, [], [], set()
        self.quotes = {'1OZ': {'conId': GOLD, 'bid': 3624.0, 'ask': 3624.25, 'currency': 'USD'}, 'NVDA': {'conId': NVDA, 'bid': 142.7, 'ask': 142.72, 'currency': 'USD'},
                       'AUDUSD': {'bid': 0.64967, 'ask': 0.6497}, 'USDJPY': {'bid': 162.0, 'ask': 162.02}}
        self.number, self.fees, self.gate_share, self.ambiguous = 9000, {}, 0.25, set()

    def ask(self, words):
        what = words[0] if words[0] != 'proposals' else f'proposals {words[2]}'
        if words[0] in self.broken or what in self.broken:
            return {'success': False, 'message': 'the database is busy'}
        return {'session': lambda: {'data': {'portfolio': {'net_liquidation': 92_000.0, 'currency': 'CAD'}, 'config': {'max_position_pct': 0.1, 'max_position_usd': 25_000.0}}},
                'account': lambda: {'data': {'cash': {'base_currency': 'CAD', 'currencies': {'USD': {'cash': -45.0, 'exchange_rate': 1.4354}, 'CAD': {'cash': 1e5, 'exchange_rate': 1.0}}}}},
                'risk': lambda: {'data': [{'limit': 'max_open_orders', 'value': 15.0}, {'limit': 'max_position_size_pct', 'value': self.gate_share}]},
                'portfolio': lambda: {'data': self.positions}, 'orders': lambda: {'data': self.orders}, 'trades': lambda: {'data': self.trades},
                'snapshot': lambda: {'success': False, 'message': f"Error: '{words[1]}' is more than one listing"} if words[1] in self.ambiguous and '--exchange' not in words else {'data': self.quotes[words[1]]}, 'resolve': lambda: {'data': [{'conId': GOLD, 'multiplier': '1'}, {'conId': 9, 'multiplier': '100'}]}, 'forex': lambda: {'data': self.quotes[words[2]]},
                'fees': lambda: {'data': [{'order_id': int(number), **self.fees.get(int(number), {'quantity': 0.0, 'fees': {}})} for number in words[1:]]},
                'proposals': lambda: {'data': self.proposals[int(words[2])]}}[words[0]]()

    def carry_out(self, _directory, _actions, said, words, _only_reduces, _refused):
        self.sent.append(words)
        args = gate.read(words).args
        if said == ('propose', None):
            number = 118 + len(self.proposals)
            asked, (target, stop) = desk_trades.of_the_words(args), args.bracket or (None, args.stop_loss)
            self.proposals[number] = {
                'id': number, 'symbol': asked.symbol, 'action': args.action, 'quantity': args.quantity, 'amount': args.amount, 'currency': asked.currency, 'sec_type': asked.kind, 'exchange': args.exchange or None, 'limit_price': args.limit,
                'take_profit_price': target, 'stop_loss_price': stop, 'trailing_stop_percent': args.trailing_stop_pct, 'trailing_stop_amount': args.trailing_stop_amt, 'reasoning': args.reasoning, 'confidence': args.confidence,
                'thesis': args.thesis, 'source': args.source, 'status': 'PENDING', 'order_ids': [], 'con_id': {'1OZ': GOLD, 'AUD': AUD, 'NVDA': NVDA}.get(asked.symbol),
                'metadata': {'future': {'last_trade': '20270127', 'multiplier': '1'}} if asked.kind == 'FUT' else {}}
            return gate.Ran(json.dumps({'proposal_id': number}), False, 1, 0)
        if said == ('approve', None):
            self.fill(args.proposal_id)
        if said == ('close', None):
            row, self.number = self.positions[0], self.number + 1
            self.trades.append({'orderId': self.number, 'conId': row['conId'], 'action': 'SELL' if row['position'] > 0 else 'BUY', 'status': 'Filled', 'filled': abs(row['position']), 'avgFillPrice': self.price})
            self.positions, self.orders = [], []
            return gate.Ran(json.dumps({'success': True, 'order_id': self.number}), False, 1, 0)
        if said == ('protect', None) and self.positions:
            row, exits = self.positions[0], []
            for kind, price in (('STP', args.stop), ('LMT', args.take_profit)):
                if price is not None:
                    self.number += 1
                    exits.append({'orderId': self.number, 'conId': row['conId'], 'action': args.action, 'orderType': kind, 'auxPrice': price if kind == 'STP' else None, 'lmtPrice': price if kind == 'LMT' else None, 'remaining': abs(row['position'])})
            for each in [each for each in self.orders if each['conId'] == row['conId']]:
                self.ended(each['orderId'], 'Cancelled', 0.0)
            self.orders += exits
            self.trades += [{'orderId': each['orderId'], 'conId': row['conId'], 'action': args.action, 'status': 'Submitted', 'filled': 0.0} for each in exits]
            return gate.Ran(json.dumps({'success': True, 'order_id': exits[0]['orderId'], 'take_profit': {'success': True, 'order_id': exits[1]['orderId']} if len(exits) > 1 else None}), False, 1, 0)
        return gate.Ran('{"success": true}', False, 1, 0)

    def ended(self, number, status, filled, price=None):
        """An order of `protect` is over, as `trades` tells it."""
        self.orders = [each for each in self.orders if each['orderId'] != number]
        for each in self.trades:
            if each['orderId'] == number:
                each.update(status=status, filled=filled, avgFillPrice=price)
        for row in self.positions:
            row['position'] += filled if row['position'] < 0 else -filled
        self.positions = [row for row in self.positions if row['position']]

    def fill(self, number, filled=None):
        p, size = self.proposals[number], self.proposals[number]['quantity']
        ids = [self.number + n for n in (1, 2, 3)]
        self.number += 3
        exits, side = {'BUY': 'SELL', 'SELL': 'BUY'}[p['action']], 1 if p['action'] == 'BUY' else -1
        p.update(status='EXECUTED', order_ids=ids, fill={'outcome': 'filled', 'filled_quantity': size, 'avg_fill_price': p['limit_price'] or self.price, 'exit_filled_quantity': 0.0, 'exit_avg_fill_price': None,
                                                           'orders': {str(ids[0]): {'filled_quantity': size}, str(ids[2]): {'filled_quantity': 0.0}}})
        if p['stop_loss_price']:
            self.orders += [{'orderId': ids[1], 'conId': p['con_id'], 'action': exits, 'orderType': 'LMT', 'lmtPrice': p['take_profit_price'], 'remaining': size},
                            {'orderId': ids[2], 'conId': p['con_id'], 'action': exits, 'orderType': 'STP', 'auxPrice': p['stop_loss_price'], 'remaining': size}]
        if p['sec_type'] != 'CASH':
            self.positions.append({'conId': p['con_id'], 'symbol': '1OZG7' if p['symbol'] == '1OZ' else p['symbol'], 'secType': p['sec_type'], 'currency': 'USD', 'position': side * size})

    def ends(self, number, price):
        """Its stop or its target was filled."""
        p = self.proposals[number]
        p['fill'].update(exit_filled_quantity=p['quantity'], exit_avg_fill_price=price)
        p['fill']['orders'][str(p['order_ids'][2])]['filled_quantity'] = p['quantity']
        self.orders, self.positions = ([row for row in rows if row['conId'] != p['con_id']] for rows in (self.orders, self.positions))


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = World()
    monkeypatch.setattr(desk_trades, 'ask', world.ask)
    monkeypatch.setattr(Budget.__init__, '__defaults__', (world.ask,))
    monkeypatch.setattr(desk_trades.time, 'time', lambda: world.now)
    monkeypatch.setattr(gate, '_carry_out', world.carry_out)
    world.path = tmp_path / 'trades.jsonl'

    def desk(name):
        directory = tmp_path / name
        directory.mkdir(exist_ok=True)
        Budget(name, world.path, 0.25, 0.5).leave(directory)
        (directory / 'open').touch()
        monkeypatch.setattr(gate, 'is_open', lambda _directory: True)

        def run(*words):
            world.now += 1.0
            return gate.run(directory, name, list(words))
        run.budget = Budget.of(directory, name)
        return run
    world.desk, world.ledger, world.price = desk, Ledger(world.path), None
    return world


def _results(world, desk=None):
    return desk_trades.results(world.ledger, desk, desk_trades.read_book(world.ask), world.ask)


def _short_gold(run, *more):
    ran = run('propose', '1OZ', 'SELL', *GOLD_WORDS, '--limit', '3624', '--bracket', '3601', '3644', *(more or SAID))
    return ran if ran.failed else run('approve', str(json.loads(ran.text)['proposal_id']))


def _short_aud(run, *more):
    ran = run('propose', 'AUDUSD', 'SELL', '--sectype', 'CASH', '--limit', '0.64967', '--bracket', '0.6481', '0.6504', *SAID, *more)
    return ran if ran.failed else run('approve', str(json.loads(ran.text)['proposal_id']))


# ── the size and the limit ───────────────────────────────────────────────────

def test_a_trade_without_a_size_is_sized_and_is_the_desks(world):
    assert not _short_gold(world.desk('gold')).failed
    assert world.proposals[118]['quantity'] == 1 and world.proposals[118]['source'] == 'desk:gold'                      # eight by the loss; one by what a position may be worth
    line, = world.ledger.of('trade')
    assert line['loss'] == pytest.approx(20 * 1.4354) and (line['desk'], line['confidence'], line['thesis'], line['contract']) == ('gold', 0.55, 'wrong above the evening range', '1OZ 2027-01-27 FUT')


def test_a_pair_is_held_by_its_value_where_its_stop_is_close(world):
    assert not _short_aud(world.desk('fx')).failed and world.proposals[118]['quantity'] == 49_000


def test_what_all_desks_can_lose_together_is_one_limit(world):
    """Three trades of a quarter of a percent: the third does not fit, whichever desk it is of."""
    a, b, c = (world.desk(name) for name in 'abc')
    words = ('propose', 'NVDA', 'BUY', '--currency', 'USD', '--limit', '142.72', '--bracket', '150', '135', *SAID)
    for run in (a, b):
        run(*words, '--quantity', '20')
        assert not run('approve', str(118 + len(world.ledger.of('trade')))).failed
    ran = c(*words)
    assert not ran.failed and world.proposals[120]['quantity'] == 1                  # what is left of the half percent
    assert 'nothing is stored' in c(*words, '--quantity', '20').text
    c(*words, '--quantity', '1')
    world.proposals[121]['quantity'] = 20
    refused = c('approve', '121')
    assert refused.failed and '0.5%' in refused.text and 'At most 1 fit' in refused.text and world.sent[-1][0] == 'propose'


def test_a_trade_beyond_a_quarter_of_a_percent_is_refused_with_what_fits(world):
    run = world.desk('gold')
    run('propose', 'NVDA', 'BUY', '--currency', 'USD', '--limit', '142.72', '--bracket', '150', '135', '--quantity', '100', *SAID)
    assert world.sent == []
    world.broken.add('snapshot')                             # not to be measured then
    run('propose', 'NVDA', 'BUY', '--currency', 'USD', '--limit', '142.72', '--bracket', '150', '135', '--quantity', '100', *SAID)
    world.broken.clear()
    ran = run('approve', '118')
    assert ran.failed and '0.25% of the account' in ran.text and 'At most 20 fit' in ran.text and 'reject this one' in ran.text and world.ledger.lines() == []


@pytest.mark.parametrize('row, stated, stored', [
    ({'symbol': 'NVDA', 'conId': NVDA, 'secType': 'STK', 'currency': 'USD', 'position': -100.0}, [], True),                    # it may close them: `approve` says what of it does
    ({'symbol': 'NVDA', 'conId': NVDA, 'secType': 'STK', 'currency': 'USD', 'position': 100.0}, [], False),
    ({'symbol': 'NVDA', 'conId': 1, 'secType': 'FUT', 'currency': 'USD', 'position': -100.0}, [], False),
    (None, ['--amount', '30000'], False), (None, ['--amount', '3000'], True)])
def test_a_stated_size_is_measured_before_it_is_stored(world, row, stated, stored):
    """Three desks proposed 90, 17 and 4, were told at `approve` that 45, 8 and 3 fit, and rejected and proposed anew (2026-12-29)."""
    world.positions = [row] if row else []
    ran = world.desk('gold')('propose', 'NVDA', 'BUY', '--currency', 'USD', '--limit', '142.72', '--bracket', '150', '135', *(stated or ['--quantity', '100']), *SAID)
    assert ran.failed is not stored and bool(world.sent) is stored, ran.text
    assert stored or 'nothing is stored' in ran.text


@pytest.mark.parametrize('left_out, says', [('--confidence', '--confidence'), ('--thesis', '--thesis'), ('--reasoning', '--reasoning')])
def test_what_opens_says_why_how_likely_and_when_it_is_wrong(world, left_out, says):
    more = [word for pair in zip(SAID[::2], SAID[1::2]) if pair[0] != left_out for word in pair]
    ran = _short_gold(world.desk('gold'), *more)
    assert ran.failed and says in ran.text and world.sent == []


def test_an_opening_without_a_stop_can_lose_all_and_a_short_one_more(world):
    run = world.desk('gold')
    for side, says in (('BUY', 'without a stop it can lose all of it'), ('SELL', 'no end to what it can lose')):
        run('propose', 'NVDA', side, '--currency', 'USD', '--limit', '142.72', '--quantity', '10', *SAID)
        ran = run('approve', str(117 + len(world.proposals)))
        assert ran.failed and says in ran.text
    run('propose', 'NVDA', 'BUY', '--currency', 'USD', '--limit', '142.72', '--quantity', '1', *SAID)
    assert not run('approve', '120').failed                    # 205 CAD, all of which it may lose


def test_a_stop_on_the_wrong_side_and_too_large_a_unit_are_said(world):
    run = world.desk('gold')
    assert 'on the side of a gain' in run('propose', '1OZ', 'SELL', *GOLD_WORDS, '--limit', '3624', '--bracket', '3601', '3600', *SAID).text
    ran = run('propose', '1OZ', 'SELL', *GOLD_WORDS, '--limit', '3624', '--bracket', '3200', '3800', *SAID)
    assert ran.failed and 'not even 1 of it fits' in ran.text and world.sent == []


@pytest.mark.parametrize('broken', ['session', 'account', 'portfolio', 'orders', 'snapshot'])
def test_what_cannot_be_read_opens_nothing(world, broken):
    run = world.desk('gold')
    run('propose', '1OZ', 'SELL', *GOLD_WORDS, '--limit', '3624', '--quantity', '1', '--bracket', '3601', '3644', *SAID)
    world.broken = {broken}
    ran = run('approve', '118')
    assert ran.failed and 'nothing is opened while' in ran.text and 'the database is busy' in ran.text and len(world.sent) == 1


def test_a_trade_of_a_desk_that_lost_its_stop_keeps_all_from_opening(world):
    _short_gold(world.desk('gold'))
    world.orders = []
    world.now += 600
    ran = _short_aud(world.desk('fx'))
    assert ran.failed and 'desk gold (proposal 118) has no stop' in ran.text
    assert not world.desk('gold')('protect', '1OZ', '--stop', '3644', '--action', 'BUY').failed


def test_the_other_ways_to_open_are_shut_and_those_to_close_are_not(world):
    run = world.desk('gold')
    for words in (['buy', 'NVDA', '--market', '--quantity', '10'], ['sell', 'NVDA', '--market', '--quantity', '10'], ['buy', 'NVDA', '--market', '--amount', '100'],
                  ['options', 'buy', 'NVDA', '-e', '2027-03-19', '-s', '150', '-r', 'C', '-q', '1', '--limit', '3']):
        assert run(*words).failed and world.sent == []
    world.positions = [{'conId': NVDA, 'symbol': 'NVDA', 'secType': 'STK', 'currency': 'USD', 'position': 17.0}]
    assert run('sell', 'NVDA', '--market', '--quantity', '18').failed and not run('sell', 'NVDA', '--market', '--quantity', '17').failed
    assert run('approve', '--all').failed


@pytest.mark.parametrize('stated', [{'symbol': 'AUD', 'currency': '', 'typed': 'AUDUSD'}, {'symbol': 'AUD', 'currency': 'USD', 'typed': None}, {'symbol': 'AUDUSD', 'currency': '', 'typed': None}, {'symbol': 'AUD', 'currency': '', 'typed': None}])
def test_a_pair_is_the_same_one_however_the_proposal_keeps_it(world, stated):
    """Paper, 2026-12-27: `propose AUDUSD` without --currency is kept as AUD with no currency, and each was refused: "what its currency is worth in CAD is not known"."""
    fx = world.desk('fx')
    fx('propose', 'AUDUSD', 'SELL', '--sectype', 'CASH', '--limit', '0.64967', '--bracket', '0.6481', '0.6504', *SAID)
    world.proposals[118].update(symbol=stated['symbol'], currency=stated['currency'], metadata={'symbol_as_typed': stated['typed']} if stated['typed'] else {})
    ran = fx('approve', '118')
    assert not ran.failed and world.ledger.of('trade')[0]['contract'] == 'AUDUSD' and world.ledger.of('trade')[0]['currency'] == 'USD', ran.text


def test_a_position_that_the_risk_gate_would_refuse_is_told_what_fits(world):
    """Nine ounces of gold lost little enough at the stop and were half of the account: the gate let them by, and the proposal was used up."""
    run = world.desk('gold')
    ran = run('propose', '1OZ', 'SELL', *GOLD_WORDS, '--limit', '3624', '--bracket', '3601', '3634', '--quantity', '9', *SAID)
    assert ran.failed and 'At most 1 fit: nothing is stored, propose that' in ran.text and world.sent == []
    run('propose', '1OZ', 'SELL', *GOLD_WORDS, '--limit', '3624', '--bracket', '3601', '3634', '--quantity', '1', *SAID)
    world.proposals[118]['quantity'] = 9
    ran = run('approve', '118')
    assert ran.failed and 'one position may be worth 9,200.00 CAD' in ran.text and 'At most 1 fit' in ran.text and world.proposals[118]['status'] == 'PENDING'


def test_of_two_listings_in_one_currency_the_one_that_was_proposed_is_priced(world):
    """META is listed on NASDAQ and in London, both in dollars. The desk had stated --exchange NASDAQ, `approve` asked for the price
    without it, and nothing could be opened in it at all (2026-12-29)."""
    world.ambiguous.add('NVDA')
    run = world.desk('gold')
    words = ('propose', 'NVDA', 'BUY', '--currency', 'USD', '--limit', '142.72', '--bracket', '150', '135', '--quantity', '10', *SAID)
    run(*words, '--exchange', 'NASDAQ')
    ran = run('approve', '118')
    assert not ran.failed and world.ledger.of('trade')[0]['symbol'] == 'NVDA', ran.text
    run(*words)
    ran = run('approve', '119')
    assert ran.failed and 'more than one listing' in ran.text


def test_the_lower_one_of_the_two_limits_of_a_position_holds(world):
    """The rule for sizes said 10% and the risk gate less: what was sized by the first was refused by the second, and the proposal used up."""
    world.gate_share = 0.06                                  # 5,520.00 CAD: one ounce is worth 5,202 of them
    run = world.desk('gold')
    assert desk_trades.read_book(world.ask).position_most == pytest.approx(5_520.0)
    ran = run('propose', '1OZ', 'SELL', *GOLD_WORDS, '--limit', '3624', '--bracket', '3601', '3634', '--quantity', '2', *SAID)
    assert ran.failed and 'At most 1 fit: nothing is stored, propose that' in ran.text and world.sent == []
    run('propose', '1OZ', 'SELL', *GOLD_WORDS, '--limit', '3624', '--bracket', '3601', '3634', '--quantity', '1', *SAID)
    world.proposals[118]['quantity'] = 2
    ran = run('approve', '118')
    assert ran.failed and 'one position may be worth 5,520.00 CAD' in ran.text and 'At most 1 fit' in ran.text
    world.broken.add('risk')                                 # it cannot be read: the trader asks for its own again
    assert desk_trades.read_book(world.ask).position_most == pytest.approx(9_200.0)


def test_a_trade_is_told_at_the_price_of_its_fill(world):
    _short_gold(world.desk('gold'))
    world.proposals[118]['fill']['avg_fill_price'] = 3625.5
    assert 'at 3625.5,' in desk_trades.in_words(_results(world)[0])


@pytest.mark.parametrize('which, price, outcome', [(0, 3610.0, 'gain'), (1, 3601.0, 'gain'), (0, 3630.0, 'loss')], ids=['the stop that was moved', 'the target that stayed', 'the stop, at a loss'])
def test_a_trade_that_a_moved_stop_ended_has_its_result(world, which, price, outcome):
    """Its orders were nobody's: the trade was closed "by another hand", with no price and no result, and those that a trailed stop ends
    are the ones that went well (2026-12-29)."""
    run = world.desk('gold')
    _short_gold(run)
    assert not run('protect', '1OZ', '--stop', '3620', '--take-profit', '3601', '--action', 'BUY').failed
    assert not run('protect', '1OZ', '--stop', '3610', '--take-profit', '3601', '--action', 'BUY').failed      # and once more: the first pair has filled nothing
    world.now += 600
    assert _results(world)[0]['ended'] is False

    pair = [each['orderId'] for each in world.orders]
    world.ended(pair[1 - which], 'Cancelled', 0.0)
    world.ended(pair[which], 'Filled', 1.0, price)
    said, = _results(world)
    assert (said['ended'], said['exit'], said['outcome']) == (True, price, outcome) and said['result'] is not None
    assert len([line for line in world.ledger.of('fill') if line['quantity']]) == 1


def test_a_part_that_a_replaced_target_sold_is_in_the_result(world):
    run = world.desk('gold')
    run('propose', '1OZ', 'SELL', *GOLD_WORDS, '--limit', '3624', '--bracket', '3601', '3630', *SAID, '--quantity', '1')
    run('approve', '118')
    world.positions[0]['position'] = -2.0
    world.proposals[118].update(quantity=2)
    world.proposals[118]['fill'].update(filled_quantity=2.0)
    run('protect', '1OZ', '--stop', '3620', '--take-profit', '3601', '--action', 'BUY')
    world.now += 600
    stop, target = (each['orderId'] for each in world.orders)
    world.ended(target, 'Cancelled', 1.0, 3601.0)            # one of two at the target, and then it was cancelled
    world.ended(stop, 'Filled', 1.0, 3620.0)
    said, = _results(world)
    assert said['ended'] and said['exit'] == pytest.approx((3601.0 + 3620.0) / 2)


def test_an_open_trade_is_told_as_it_stands(world):
    """An entry that waited read like one that was filled, how it stood had to be asked, and "wrong if: wrong if ..." (2026-12-29)."""
    _short_gold(world.desk('gold'))
    row, fill = world.positions[0], world.proposals[118]['fill']
    row.update(unrealizedPNL=16.5, currency='USD')
    said = desk_trades.in_words(_results(world)[0])
    assert 'target 3601' in said and said.endswith('so far +16.50 USD before what it costs to close') and 'wrong if: above the evening range' in said and 'filled' not in said.lower()

    row['position'] *= 2                                     # somebody else holds as much: what it says is not this trade's
    assert 'so far' not in desk_trades.in_words(_results(world)[0])

    world.positions.clear()                                  # and nothing is filled
    fill.update(outcome='working', filled_quantity=0.0, avg_fill_price=None, orders={number: {'filled_quantity': 0.0} for number in fill['orders']})
    entry = world.proposals[118]['order_ids'][0]
    world.orders.append({'orderId': entry, 'conId': GOLD, 'action': 'SELL', 'orderType': 'LMT', 'lmtPrice': 3624.0, 'remaining': world.proposals[118]['quantity']})
    assert desk_trades.in_words(_results(world)[0]).endswith('NOT FILLED YET')


# ── what closes goes out ─────────────────────────────────────────────────────

def test_an_exit_is_asked_for_nothing(world):
    """Whatever cannot be read, and with nothing left to lose."""
    gold, fx = world.desk('gold'), world.desk('fx')
    _short_gold(gold), _short_aud(fx)
    gold('propose', '1OZ', 'BUY', *GOLD_WORDS, '--market', '--quantity', '1')
    fx('propose', 'AUDUSD', 'BUY', '--sectype', 'CASH', '--market', '--quantity', '49000')
    world.broken, world.price = {'session', 'account', 'orders', 'snapshot', 'forex', 'proposals 119'}, 0.649
    assert not fx('approve', '121').failed and world.ledger.lines()[-1]['kind'] == 'close'
    world.broken = set()
    assert not gold('approve', '120').failed and not gold('close', '--conid', str(GOLD), '--yes').failed and not gold('cancel', '9002').failed


def test_an_exit_does_not_wait_for_another_desk(world, monkeypatch):
    fx = world.desk('fx')
    _short_aud(fx)
    fx('propose', 'AUDUSD', 'BUY', '--sectype', 'CASH', '--market', '--quantity', '49000')
    monkeypatch.setattr(desk_trades, 'WAITED_FOR_S', 0.2)
    world.price = 0.649
    with world.ledger.held() as mine:
        assert mine and 'another desk is trading' in _short_gold(world.desk('gold')).text
        began = time.monotonic()
        assert not fx('approve', '119').failed and time.monotonic() - began < 5


def test_a_pair_that_is_closed_is_not_closed_again(world):
    """The second one would open the other side, without a stop."""
    fx = world.desk('fx')
    _short_aud(fx)
    world.price = 0.6490
    for number in (119, 120):
        fx('propose', 'AUDUSD', 'BUY', '--sectype', 'CASH', '--market', '--quantity', '49000')
        ran = fx('approve', str(number))
        assert ran.failed is (number == 120)
    fx('propose', 'AUDUSD', 'BUY', '--sectype', 'CASH', '--market', '--quantity', '60000')
    assert fx('approve', '121').failed


def test_more_than_is_open_is_said_and_nothing_is_sent(world):
    fx = world.desk('fx')
    _short_aud(fx)
    fx('propose', 'AUDUSD', 'BUY', '--sectype', 'CASH', '--market', '--quantity', '60000')
    ran = fx('approve', '119')
    assert ran.failed and 'propose 49000 to close' in ran.text.replace(',', '')


# ── what came of them ────────────────────────────────────────────────────────

def test_a_trade_that_reached_its_target_is_kept_with_what_was_expected(world):
    _short_gold(world.desk('gold'))
    world.now += 600
    world.ends(118, 3601.0)
    each, = _results(world)
    assert each['ended'] and each['result'] == pytest.approx((23 - 1.7) * 1.4354, abs=0.01) and each['r'] == pytest.approx(21.3 / 20, abs=0.01) and each['outcome'] == 'gain'
    world.proposals.clear()                                  # it is written down, and not asked for again
    assert _results(world)[0]['result'] == each['result']


def test_a_trade_that_was_closed_by_hand_has_the_price_of_that_order(world):
    gold = world.desk('gold')
    _short_gold(gold)
    world.now, world.price = world.now + 600, 3610.0
    gold('close', '--conid', str(GOLD), '--yes')
    each, = _results(world)
    assert each['exit'] == 3610.0 and each['result'] == pytest.approx((14 - 1.7) * 1.4354, abs=0.01)


def test_two_trades_after_one_another_each_have_their_own_exit(world):
    fx = world.desk('fx')
    for price in (0.6490, 0.6500):
        _short_aud(fx)
        world.orders, world.price = [], price
        fx('propose', 'AUDUSD', 'BUY', '--sectype', 'CASH', '--market', '--quantity', '49000')
        fx('approve', str(117 + len(world.proposals)))
    assert [(each['exit'], each['outcome']) for each in _results(world)] == [(0.6490, 'gain'), (0.6500, 'loss')]


def test_a_fill_that_the_positions_do_not_show_yet_is_not_an_end(world):
    """The list of positions is a moment behind the fill: a trade was over before it had begun."""
    _short_gold(world.desk('gold'))
    held, world.positions = world.positions, []
    each, = _results(world)
    assert not each['ended'] and each['held'] == 1
    world.now, world.positions = world.now + 600, held
    assert not _results(world)[0]['ended']
    world.positions = []
    assert _results(world)[0]['ended'] and _results(world)[0]['result'] is None


def test_what_was_never_filled_is_no_trade_and_takes_nothing_of_the_limit(world):
    _short_gold(world.desk('gold'))
    world.proposals[118].update(fill={'outcome': 'cancelled_unfilled', 'filled_quantity': 0.0, 'exit_filled_quantity': 0.0, 'avg_fill_price': None})
    world.orders, world.positions = [], []
    assert _results(world) == [] and desk_trades.record([])['says'] == 'no trade has ended yet'


def test_a_sending_of_which_nothing_is_known_takes_its_part_of_the_limit(world):
    _short_gold(world.desk('gold'))
    world.proposals[118].update(status='APPROVED', fill=None)
    (trade, stands), = desk_trades.standings(world.ledger, desk_trades.read_book(world.ask), world.ask)
    assert stands.loss == trade['loss'] > 0 and stands.unknown


def test_a_stop_that_was_moved_to_the_entry_gives_its_part_back(world):
    gold = world.desk('gold')
    _short_gold(gold)
    before = gold.budget.facts()
    world.orders[1]['auxPrice'] = 3624.0
    after = gold.budget.facts()
    assert '431.29 CAD' in before['all_open_trades_of_called_llms_may_lose'] and '460.00 CAD of it are left' in after['all_open_trades_of_called_llms_may_lose']


def test_the_llm_is_told_what_is_left_what_is_open_and_what_to_look_back_on(world):
    gold = world.desk('gold')
    _short_gold(gold)
    facts = gold.budget.facts()
    assert facts['one_trade_may_lose'] == '230.00 CAD' and facts['open'][0].startswith('#118 SELL 1 1OZ') and 'to_look_back_on' not in facts and world.desk('fx').budget.facts()['open'] == 'none'
    world.now += 600
    world.ends(118, 3644.0)
    assert 'wrong if: above the evening range' in gold.budget.facts()['to_look_back_on'][0]
    gold.budget.over('I looked back.\n- **REVIEW #118:** expected 3601, the dollar turned; wait for it next time\nREVIEW #7: not mine\nOUTCOME: flat')
    assert 'to_look_back_on' not in gold.budget.facts() and _results(world)[0]['review'] == 'expected 3601, the dollar turned; wait for it next time' and len(world.ledger.of('review')) == 1


def test_the_record_holds_the_chances_against_what_came():
    rows = [{'ended': True, 'result': result, 'r': r, 'confidence': given, 'base': 'CAD'} for result, r, given in ((30.0, 1.0, 0.6), (-30.0, -1.0, 0.6), (-30.0, -1.1, 0.7), (10.0, 0.3, 0.4))]
    said = desk_trades.record(rows + [{'ended': False, 'result': None}])
    assert (said['closed'], said['won'], said['won_pct'], said['chance_given_pct'], said['result'], said['mean_r']) == (4, 2, 50.0, 57.5, -20.0, -0.2)
    assert said['by_chance_given'] == [{'given': '0% to 50%', 'trades': 1, 'won': 1}, {'given': '60% to 70%', 'trades': 2, 'won': 1}, {'given': '70% to 100%', 'trades': 1, 'won': 0}] and 'says nothing yet' in said['says']


def test_the_result_is_after_what_ibkr_charged_in_the_currency_that_it_did(world):
    """The AUDUSD of 2026-12-27: 40 cents of gain, and 2.8684 CAD for each of its two orders."""
    fx = world.desk('fx')
    _short_aud(fx, '--quantity', '20000')
    world.orders, world.price = [], 0.64965
    fx('propose', 'AUDUSD', 'BUY', '--sectype', 'CASH', '--market', '--quantity', '20000')
    fx('approve', '119')
    each, = _results(world)                                  # IBKR has not said it yet: about
    assert not each['costs_known'] and 'after about its costs' in desk_trades.in_words(each) and 'which it has not said' in desk_trades.record([each])['says']
    world.fees = {9001: {'quantity': 20_000.0, 'fees': {'CAD': 2.8684}}, 9004: {'quantity': 10_000.0, 'fees': {'CAD': 1.4342}}}
    assert not _results(world)[0]['costs_known']             # and of a part of it is not of it
    world.fees[9004] = {'quantity': 20_000.0, 'fees': {'CAD': 2.8684}}
    each, = _results(world)
    assert each['costs_known'] and each['costs'] == 5.74 and each['result'] == pytest.approx(0.4 * 1.4354 - 5.7368, abs=0.01) and each['outcome'] == 'loss' and 'after its costs' in desk_trades.in_words(each)
    world.fees = {}                                          # it is written down
    assert _results(world)[0]['costs'] == 5.74


def test_an_exit_that_closed_two_trades_costs_each_its_part(world):
    world.fees = {1: {'quantity': 10_000.0, 'fees': {'CAD': 2.0}}, 2: {'quantity': 40_000.0, 'fees': {'CAD': 4.0}}}
    assert desk_trades._charged([(1, 10_000.0, 1.0), (2, 40_000.0, 0.25)], desk_trades.read_book(world.ask), world.ask) == pytest.approx(3.0)


def test_what_opens_is_shown_its_fee_and_what_closes_does_not_wait_for_one(world):
    fx = world.desk('fx')
    _short_aud(fx)
    fx('propose', 'AUDUSD', 'BUY', '--sectype', 'CASH', '--market', '--quantity', '49000')
    assert ['--preview-fee' in words for words in world.sent if words[0] == 'propose'] == [True, False]


# ── around it ────────────────────────────────────────────────────────────────

def test_without_a_limit_that_was_stated_the_gate_is_what_it_was(world, tmp_path):
    (tmp_path / 'bare').mkdir()
    assert not gate.run(tmp_path / 'bare', 'bare', 'buy NVDA --market --quantity 10').failed and world.ledger.lines() == []


def test_a_limit_that_cannot_be_read_is_none_that_is_missing(world, tmp_path):
    (tmp_path / 'broken').mkdir()
    (tmp_path / 'broken' / 'budget.json').write_text('{')
    with pytest.raises(ValueError):
        gate.run(tmp_path / 'broken', 'broken', 'buy NVDA --market --quantity 10')
    assert world.sent == []


def test_a_yen_is_valued_by_its_pair_and_a_half_line_is_passed_over(world):
    book = desk_trades.read_book(world.ask)
    assert desk_trades.rate_of('JPY', book, world.ask) == pytest.approx(1.4354 / 162.01)
    world.path.write_text('{"kind": "trade", "prop')
    world.ledger.write(kind='review', proposal=1, words='x')
    assert [line['kind'] for line in world.ledger.lines()] == ['review']


def test_cents_and_contract_sizes_are_counted(world):
    world.quotes['ZC'] = {'conId': 5, 'bid': 447.0, 'ask': 447.5, 'currency': 'USD', 'price_magnifier': 100}
    asked = desk_trades.of_a_proposal({'symbol': 'ZC', 'sec_type': 'FUT', 'action': 'BUY', 'quantity': 1, 'limit_price': 447.5, 'stop_loss_price': 440.0, 'con_id': 5, 'currency': 'USD',
                                       'metadata': {'future': {'last_trade': '20270312', 'multiplier': '5000'}}})
    price = desk_trades.priced(asked, desk_trades.read_book(world.ask), world.ask)
    assert desk_trades.risk_budget.loss_at_stop(1, price.entry, price.stop, False, price.point) == pytest.approx(7.5 * 50 * 1.4354)
    with pytest.raises(ValueError, match='another listing'):
        desk_trades.priced(asked._replace(con_id=6), desk_trades.read_book(world.ask), world.ask)
