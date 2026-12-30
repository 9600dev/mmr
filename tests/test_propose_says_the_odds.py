"""`propose` answers with what a trade gains, loses and needs.

A desk sold 90 NVDA short at 136.40 on 2026-12-30 with a target of 135.15 and a stop of 137.65, at a chance of 42% by its own
word: the same to gain as to lose, which loses at anything under a half. It was asked for that chance, and nothing did the sum.
"""
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from trader import mmr_cli as cli

FEE = {'fee': 1.25, 'currency': 'USD'}


def _propose(words, capsys, *, as_json=True, fee=FEE, snapshot=None, quantity=None, listing=None):
    sdk = MagicMock()
    sdk.last_resolved = SimpleNamespace(**{'currency': 'USD', 'multiplier': '', 'secType': 'STK', **(listing or {})})
    sdk.propose.return_value = (211, {}, {'bid': 136.44, 'ask': 136.46, 'last': 136.45} if snapshot is None else snapshot)
    sdk.proposal_detail.side_effect = lambda _id: {'quantity': quantity, 'amount': None, 'metadata': {}} if quantity else None
    sdk.fee_preview_of.return_value = fee
    sdk.refused_for_want_of_permission.return_value = []
    sdk.future_contract.return_value = SimpleNamespace(conId=9, contractMonth='202702', lastTradeDateOrContractMonth='20270127', multiplier='10')
    cli.dispatch(sdk, cli.build_parser().parse_args([*(['--json'] if as_json else []), 'propose', *words.split()]))
    said = capsys.readouterr()
    return json.loads(said.out) if as_json else ' '.join((said.out + said.err).split())


SHORT = 'NVDA SELL --quantity 90 --limit 136.40 --currency USD --bracket 135.15 137.65 --preview-fee'


def test_a_desk_is_told_that_it_loses_by_its_own_chance(capsys):
    said = _propose(SHORT + ' --confidence 0.42 --source desk:usmo', capsys)
    assert said['data']['odds'] == {
        'chance_needed_pct': 51.1, 'gain_at_target': 112.5, 'loss_at_stop': 112.5, 'costs': 2.5, 'currency': 'USD', 'chance_given_pct': 42.0, 'on_average': -20.5,
        'says': 'by your own chance of 42% this trade loses 20.50 USD on average if it ends at its target or its stop: it needs 51%. '
                'As it is it is not worth an approval: another target or stop, or no trade'}
    assert said['data']['odds']['says'] in said['notes']


def test_one_that_gains_by_its_own_chance_is_told_the_figures_and_no_more(capsys):
    said = _propose(SHORT.replace('135.15', '133.00') + ' --confidence 0.42 --source desk:usmo', capsys)
    odds = said['data']['odds']
    assert (odds['gain_at_target'], odds['loss_at_stop'], odds['on_average'], odds['chance_needed_pct']) == (306.0, 112.5, 60.77, 27.5) and 'says' not in odds
    assert not any('chance' in note for note in said.get('notes', []))


def test_the_confidence_of_anybody_else_is_no_chance(capsys):
    """It sizes a trade there, and one that states none has a confidence of 0."""
    for words in (SHORT, SHORT + ' --confidence 0.42', SHORT + ' --source desk:usmo'):
        assert set(_propose(words, capsys)['data']['odds']) == {'chance_needed_pct', 'gain_at_target', 'loss_at_stop', 'costs', 'currency'}


@pytest.mark.parametrize('words, more, odds', [
    ('NVDA BUY --market --quantity 10 --currency USD --bracket 140 134', {}, (35.5, 24.5, None, 40.8)),                                  # of a market order from the middle of its quote
    ('NVDA BUY --market --quantity 10 --currency USD --bracket 140 134', {'snapshot': {'last': 136.0}}, (40.0, 20.0, None, 33.3)),
    ('1OZ SELL --sectype FUT --expiration 2027-02 --quantity 2 --limit 3543 --currency USD --bracket 3523 3555', {'listing': {'multiplier': '10'}}, (400.0, 240.0, None, 37.5)),
    ('LLOY BUY --quantity 1000 --limit 94 --currency GBP --bracket 98 92', {'snapshot': {'price_magnifier': 100}, 'listing': {'currency': 'GBP'}}, (40.0, 20.0, None, 33.3))])
def test_the_money_is_that_of_the_instrument(words, more, odds, capsys):
    said = _propose(words, capsys, **more)['data']['odds']
    assert (said['gain_at_target'], said['loss_at_stop'], said['costs'], said['chance_needed_pct']) == odds


def test_a_fee_in_another_currency_or_that_is_not_known_is_not_added(capsys):
    for fee in ({'fee': 3.0, 'currency': 'CAD'}, {'fee': None, 'why': 'IB does not say'}):
        assert _propose(SHORT, capsys, fee=fee)['data']['odds']['costs'] is None


def test_without_a_size_it_is_the_chance_alone(capsys):
    said = _propose('NVDA SELL --limit 136.40 --currency USD --bracket 135.15 137.65 --confidence 0.42 --source desk:x', capsys)['data']['odds']
    assert said['chance_needed_pct'] == 50.0 and 'gain_at_target' not in said and said['says'].startswith('by your own chance of 42% this trade loses on average if')


@pytest.mark.parametrize('words', [
    'NVDA SELL --quantity 90 --limit 136.40 --currency USD', 'NVDA SELL --quantity 90 --limit 136.40 --currency USD --stop-loss 137.65',
    'NVDA SELL --quantity 90 --market --currency USD --bracket 135.15 137.65'])
def test_there_is_nothing_to_say_without_a_target_a_stop_and_a_price(words, capsys):
    assert 'odds' not in _propose(words, capsys, snapshot={})['data']


def test_a_person_reads_a_line(capsys):
    assert ('Odds: 112.50 to gain and 112.50 to lose, in USD, and about 2.50 of costs: needs a chance of 51.1% to come out even'
            in _propose(SHORT, capsys, as_json=False))
