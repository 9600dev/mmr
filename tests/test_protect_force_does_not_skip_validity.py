"""`mmr protect --force` overrules a judgement about the market, never the
validity of the order.

Seen on the paper gateway on 2026-12-21 (the US regular session): a position
of 5 SOFI under a bracket - a take-profit and a stop working. `mmr protect
SOFI --trail 0` was refused, in words that ended "--force places this order as
given". With `--force` it was: the request reached trader_service, which
cancelled both bracket legs to make room, sent a trailing stop that states no
trail, had it rejected by IB (321, "You must enter a Trailing Amount for TRAIL
Order") and could put back the stop but not the take-profit.

`--force` exists for a trigger on the WRONG SIDE of the market, or a market
price that is not known - a judgement the operator may overrule. A value that
is no value (zero, negative, not a number, a trail of 100% or more) is not
that: it is refused with or without the flag, and the refusal no longer
offers it. The server half - the structural check that does not look at a
trailing stop's parameters - is the execution model's finding FN-Y and is not
changed here; this closes the way an operator can type it.
"""
from __future__ import annotations

import json

import pytest

from agent_surface_harness import (AccountRpc, Holding, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr, sdk_over)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from trader import mmr_cli

SOFI = 494162724
BOOK = (Holding('SOFI', SOFI, 5.0, primary='NASDAQ', price=13.21, daily_pnl=0.1),)


def _protect(*words):
    rpc = AccountRpc(BOOK)
    result = run_mmr(['--json', 'protect', 'SOFI', *words], sdk_over(rpc))
    sent = [call.name for call in rpc.calls if call.name == 'place_standalone_order']
    return result, json.loads(result.stdout[result.stdout.index('{'):]), sent


@pytest.mark.parametrize('words', [
    ('--trail', '0'), ('--trail', '-3'), ('--trail', 'nan'), ('--trail', '100'), ('--trail', '150'),
    ('--stop', '0'), ('--stop', '-5'), ('--stop', 'inf'), ('--take-profit', '0'), ('--take-profit', '-1'),
], ids=' '.join)
@pytest.mark.parametrize('force', [(), ('--force',)], ids=['plain', 'with --force'])
def test_a_value_that_is_no_value_is_refused_with_or_without_force_and_nothing_is_asked_of_the_trader(words, force):
    result, reply, sent = _protect(*words, *force)

    assert reply['success'] is False and result.returncode == 1
    assert sent == [], 'an order with an unusable value was sent to trader_service'
    assert 'Nothing was placed or cancelled' in reply['message']
    assert '--force' not in reply['message'], 'the refusal offers a flag that does not apply'


def test_force_still_overrules_a_trigger_on_the_wrong_side_of_the_market():
    """What the flag is for: a SELL stop above a 13.21 market."""
    refused, reply, sent = _protect('--stop', '20')
    assert reply['success'] is False and sent == [] and '--force places this order as given' in reply['message']

    forced, reply, sent = _protect('--stop', '20', '--force')
    assert sent == ['place_standalone_order']


@pytest.mark.parametrize('words', [('--stop', '12'), ('--trail', '3'), ('--take-profit', '14.5')], ids=' '.join)
def test_a_usable_value_on_the_right_side_goes_to_the_trader_as_before(words):
    result, reply, sent = _protect(*words)

    assert sent == ['place_standalone_order']


@pytest.mark.parametrize('kind, value, said', [
    ('TRAIL', 0, 'TRAIL value must be a finite positive number'),
    ('STP', float('nan'), 'STP value must be a finite positive number'),
    ('LMT', -1, 'LMT value must be a finite positive number'),
    ('TRAIL', 100, 'must be below 100'),
    ('STP', None, 'STP value must be a finite positive number'),
    ('TRAIL', 'abc', 'TRAIL value must be a finite positive number'),
])
def test_the_words_are_the_rules(kind, value, said):
    assert said in mmr_cli._protect_value_error(kind, value)


@pytest.mark.parametrize('kind, value', [('TRAIL', 3), ('TRAIL', 99.9), ('STP', 0.01), ('LMT', 14.5)])
def test_a_usable_value_has_nothing_wrong_with_it(kind, value):
    assert mmr_cli._protect_value_error(kind, value) is None
