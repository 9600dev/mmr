"""`mmr strategies adopt NAME CONID --attest` shows the operator what it tied.

After a restore the attested adopt of a holding that already has its owner
ties the stop the holding's row records (BUG-81; the owner's answer to Q13 of
2026-12-15: "the attested `adopt` shows the recorded stop and ties it to the
position"). The executor's reply then carries ``restored_stop`` and
``adopted_stop`` - the dictionary pinned at the executor in
tests/test_restored_stop_release.py - and THIS line of the CLI is the only
place the operator is shown the stop: order id, size, trigger, status, what it
had filled, and that the ownership epoch did not change. With the branch taken
out of ``_handle_strategies`` every other test of the unit still passed.

Through the real parser and the real handler; the SDK is a stand-in that
answers with the reply.
"""
from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from trader import mmr_cli as cli
from trader.common.reactivex import SuccessFail

CONID = 1111
LEGACY = dict(strategy='alpha', conid=CONID, quantity=140.0, avg_cost=100.0, ownership_epoch='e1',
              ownership_started_at='2026-12-01T00:00:00+00:00', adopted_protective_intents=['p1'])
# What AutoExecutor._adopt_restored_stop_on_worker answers.
TIED = dict(LEGACY, restored_stop=True, attestation='restore-adoption:2026-12-15T00:00:00+00:00',
            adopted_stop=dict(order_id=900, quantity=140.0, filled=0.0, status='Submitted', trigger=92.0))


def _adopt_says(monkeypatch, reply, *extra):
    said = []
    monkeypatch.setattr(cli, 'print_status', lambda message, success=True: said.append((message, success)))
    sdk = MagicMock()
    sdk.adopt_legacy_holding.return_value = reply
    cli._dispatch(sdk, cli.build_parser().parse_args(['strategies', 'adopt', 'alpha', str(CONID), *extra]))
    return said, sdk


def test_the_adopt_of_a_restored_holding_shows_the_stop_it_tied(monkeypatch):
    said, sdk = _adopt_says(monkeypatch, SuccessFail.success(obj=TIED), '--attest')

    sdk.adopt_legacy_holding.assert_called_once_with('alpha', CONID, None)
    assert said == [('Tied protective order 900 (SELL STP 140.0 @ 92.0, Submitted, 0.0 filled) to alpha conId 1111: '
                     '140.0 @ 100.0 (ownership epoch e1 unchanged)', True)]


def test_a_tied_stop_that_had_already_filled_is_shown_with_its_fill_and_no_trigger(monkeypatch):
    filled = dict(TIED, adopted_stop=dict(order_id=900, quantity=140.0, filled=140.0, status='Filled', trigger=None))

    said, _sdk = _adopt_says(monkeypatch, SuccessFail.success(obj=filled), '--attest')

    assert said == [('Tied protective order 900 (SELL STP 140.0, Filled, 140.0 filled) to alpha conId 1111: '
                     '140.0 @ 100.0 (ownership epoch e1 unchanged)', True)]


@pytest.mark.parametrize('reply', [
    LEGACY,
    dict(LEGACY, adopted_stop=dict(order_id=900)),      # a stop is shown only when the reply says it tied one
    dict(LEGACY, restored_stop=True),
    dict(LEGACY, restored_stop=False, adopted_stop=dict(order_id=900)),
])
def test_a_legacy_adoption_prints_the_line_it_always_has(monkeypatch, reply):
    said, _sdk = _adopt_says(monkeypatch, SuccessFail.success(obj=reply), '--attest')

    assert said == [('Adopted alpha conId 1111: 140.0 @ 100.0 (ownership epoch e1)', True)]


def test_a_refused_adoption_and_one_without_its_attestation_say_so(monkeypatch):
    said, _sdk = _adopt_says(monkeypatch, SuccessFail.fail(error='its size does not fit the holding'), '--attest')
    assert said == [('Adopt failed: its size does not fit the holding', False)]

    said, sdk = _adopt_says(monkeypatch, SuccessFail.success(obj=TIED))
    assert not sdk.adopt_legacy_holding.called and len(said) == 1 and said[0][1] is False
    assert '--attest' in said[0][0]
