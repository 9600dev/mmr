"""The contracts on proposal.py have teeth, run on every call, and patch nothing.

``exit_geometry_errors`` and ``protective_trigger_error`` carry ``deal``
postconditions. A contract is only worth its runtime if (1) it refuses the
answer a broken body would give, (2) it is actually evaluated when the
function is called, and (3) evaluating it cannot hurt.

(1) is shown here WITHOUT mutating anything: each postcondition is handed the
real arguments and the WRONG answer - the one each catalogued wrong
implementation returns (stop exactly at the entry accepted, the SELL
inverted-bracket rule gone, an unknown market accepted, ...) - and must refuse
it. That matters more than usual for these two functions, because CrossHair
does not get past their side normalisation (``(action or '').upper()`` before
any float work): measured 2026-12-10, it reported "no counterexample" for nine
of ten seeded mutants. The contracts are enforced at runtime and by this
table, not by the symbolic check.

(3): ``deal.has()`` and ``deal.pure`` are deliberately absent. They replace
``sys.stdout``, ``sys.stderr`` and ``socket.socket`` process-wide while the
function runs; these functions run inside trader_service, beside other threads.
"""
import socket
import sys

import deal
import pytest

from trader.trading import proposal
from trader.trading.proposal import exit_geometry_errors, protective_trigger_error


def _refused_by(function, wrong_answer, *args, **kwargs):
    """The messages of the postconditions that refuse ``wrong_answer`` for this call."""
    messages = []
    for contract in deal.introspection.get_contracts(function):
        try:
            contract.validate(*args, result=wrong_answer, **kwargs)
        except deal.PostContractError:
            messages.append(contract.message)
    return messages


# ---------------------------------------------------------------------------
# what is declared
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('function, count', [(exit_geometry_errors, 8), (protective_trigger_error, 8)])
def test_the_contracts_are_postconditions_only(function, count):
    kinds = [type(contract).__name__ for contract in deal.introspection.get_contracts(function)]
    assert kinds == ['Ensure'] * count, (
        'only deal.ensure belongs here: has()/pure patch sys.stdout, sys.stderr and socket.socket '
        f'process-wide during the call, and safe/raises change which exception a caller sees: {kinds}')
    assert all(contract.message for contract in deal.introspection.get_contracts(function))


def test_calling_them_leaves_the_process_streams_and_sockets_alone(monkeypatch):
    seen = []
    watch = lambda leg, level, upward: (  # noqa: E731
        seen.append((sys.stdout, sys.stderr, socket.socket)) or False)
    before = (sys.stdout, sys.stderr, socket.socket)
    monkeypatch.setattr(proposal, '_reaches', watch)                  # called from inside the contracts
    assert exit_geometry_errors('BUY', 'LIMIT', 10.0, 'STOP_LOSS', stop_loss_price=8.25) == []
    assert protective_trigger_error('SELL', 'TRAIL', 5.5, None) is None
    assert seen and all(state == before for state in seen)


# ---------------------------------------------------------------------------
# they run on every call
# ---------------------------------------------------------------------------

def test_a_postcondition_is_evaluated_when_the_function_is_called(monkeypatch):
    """``_reaches`` is contract vocabulary: no function body uses it. Made to answer "the leg
    is through the level", it turns a correct acceptance into a contract violation - which
    can only surface if the postconditions run on an ordinary call."""
    assert exit_geometry_errors('BUY', 'LIMIT', 10.0, 'STOP_LOSS', stop_loss_price=8.25) == []
    assert protective_trigger_error('SELL', 'STP', 7.0, 7.72) is None
    monkeypatch.setattr(proposal, '_reaches', lambda leg, level, upward: True)
    with pytest.raises(deal.PostContractError, match='accepted a '):
        exit_geometry_errors('BUY', 'LIMIT', 10.0, 'STOP_LOSS', stop_loss_price=8.25)
    with pytest.raises(deal.PostContractError, match='already reached'):
        protective_trigger_error('SELL', 'STP', 7.0, 7.72)


# ---------------------------------------------------------------------------
# each contract refuses the wrong answer
# ---------------------------------------------------------------------------

ACCEPTED = []          # the wrong answer of a body that lets a wrong-side leg through

GEOMETRY = [
    # (what a wrong body does, arguments, the answer it gives, the contract that must refuse it)
    ('P1 BUY stop exactly AT the entry accepted',
     dict(action='BUY', order_type='LIMIT', limit_price=10.0, exit_type='STOP_LOSS', stop_loss_price=10.0),
     ACCEPTED, 'accepted a stop at or beyond the entry'),
    ('P2 SELL stop exactly AT the entry accepted',
     dict(action='SELL', order_type='LIMIT', limit_price=10.0, exit_type='STOP_LOSS', stop_loss_price=10.0),
     ACCEPTED, 'accepted a stop at or beyond the entry'),
    ('the 2026-11-14 defect: BUY @ 5 with a stop at 50',
     dict(action='BUY', order_type='LIMIT', limit_price=5.0, exit_type='STOP_LOSS', stop_loss_price=50.0),
     ACCEPTED, 'accepted a stop at or beyond the entry'),
    ('a MARKET entry judged against no quote although one was given',
     dict(action='BUY', order_type='MARKET', limit_price=None, exit_type='STOP_LOSS', stop_loss_price=150.0,
          reference_price=100.0),
     ACCEPTED, 'accepted a stop at or beyond the entry'),
    ('P3 BUY target exactly AT the entry accepted',
     dict(action='BUY', order_type='LIMIT', limit_price=10.0, exit_type='BRACKET', take_profit_price=10.0,
          stop_loss_price=5.0),
     ACCEPTED, 'accepted a take-profit at or inside the entry'),
    ('P4 SELL target exactly AT the entry accepted',
     dict(action='SELL', order_type='LIMIT', limit_price=10.0, exit_type='BRACKET', take_profit_price=10.0,
          stop_loss_price=15.0),
     ACCEPTED, 'accepted a take-profit at or inside the entry'),
    ('the SELL inverted-bracket rule deleted',
     dict(action='SELL', order_type='MARKET', limit_price=None, exit_type='BRACKET', take_profit_price=12.0,
          stop_loss_price=8.0),
     ACCEPTED, 'accepted a bracket whose stop is at or beyond its take-profit'),
    ('a BUY bracket with stop == target accepted',
     dict(action='BUY', order_type='MARKET', limit_price=None, exit_type='BRACKET', take_profit_price=9.0,
          stop_loss_price=9.0),
     ACCEPTED, 'accepted a bracket whose stop is at or beyond its take-profit'),
    ('P5 a trail of exactly 100% accepted',
     dict(action='BUY', order_type='LIMIT', limit_price=10.0, exit_type='TRAILING_STOP',
          trailing_stop_percent=100.0),
     ACCEPTED, 'accepted a trailing percent of 100 or more'),
    ('P6 the trailing-amount rule deleted',
     dict(action='BUY', order_type='LIMIT', limit_price=10.0, exit_type='TRAILING_STOP',
          trailing_stop_amount=10.0),
     ACCEPTED, 'accepted a trailing amount at or above the entry'),
    ('a correct bracket refused',
     dict(action='BUY', order_type='LIMIT', limit_price=10.0, exit_type='BRACKET', take_profit_price=12.5,
          stop_loss_price=8.25),
     ['take_profit_price 12.5 is wrong'], 'refused exit legs none of which is on the wrong side'),
    ('a stop refused although no entry price is known',
     dict(action='BUY', order_type='MARKET', limit_price=None, exit_type='STOP_LOSS', stop_loss_price=150.0),
     ['stop_loss_price 150 is wrong'], 'refused exit legs none of which is on the wrong side'),
    ('an order with no exit legs refused',
     dict(action='BUY', order_type='LIMIT', limit_price=10.0, exit_type='NONE', stop_loss_price=50.0),
     ['stop_loss_price 50 is wrong'], 'refused an order that has no exit legs to judge'),
    ('a side that is not BUY or SELL judged anyway',
     dict(action='HOLD', order_type='LIMIT', limit_price=10.0, exit_type='STOP_LOSS', stop_loss_price=50.0),
     ['stop_loss_price 50 is wrong'], 'refused an order that has no exit legs to judge'),
    ('a refusal with no text',
     dict(action='BUY', order_type='LIMIT', limit_price=10.0, exit_type='STOP_LOSS', stop_loss_price=50.0),
     [''], 'every refusal says why'),
]


@pytest.mark.parametrize('wrong_body, arguments, wrong_answer, contract', GEOMETRY,
                         ids=[case[0] for case in GEOMETRY])
def test_the_geometry_contract_refuses_the_answer_of_each_wrong_body(wrong_body, arguments, wrong_answer, contract):
    refused_by = _refused_by(exit_geometry_errors, wrong_answer, **arguments)
    assert any(contract in message for message in refused_by), (wrong_body, refused_by)
    # ... and the answer the real body gives satisfies every postcondition (they ran on this call)
    right = exit_geometry_errors(**arguments)
    assert bool(right) != bool(wrong_answer) or wrong_answer == ['']
    assert _refused_by(exit_geometry_errors, right, **arguments) == []


REFUSED = 'refused for some reason'

TRIGGER = [
    ('SELL stop exactly AT the market accepted', ('SELL', 'STP', 7.72, 7.72), None, 'already reached'),
    ('the incident: SELL stop at 50 on a 7.72 stock accepted', ('SELL', 'STP', 50.0, 7.72), None, 'already reached'),
    ('BUY stop exactly AT the market accepted', ('BUY', 'STP', 7.72, 7.72), None, 'already reached'),
    ('SELL take-profit exactly AT the market accepted', ('SELL', 'LMT', 7.72, 7.72), None, 'already reached'),
    ('BUY take-profit never checked', ('BUY', 'LMT', 9.0, 7.72), None, 'already reached'),
    ('an unknown market passes', ('SELL', 'STP', 7.0, None), None, 'without a market price'),
    ('a NaN market passes', ('BUY', 'LMT', 7.0, float('nan')), None, 'without a market price'),
    ('a trail of exactly 100% accepted', ('SELL', 'TRAIL', 100.0, 7.72), None, 'trailing percent of 100 or more'),
    ('an unsupported type passes', ('SELL', 'MKT', 5.0, 7.72), None, 'not STP, LMT or TRAIL'),
    ('a side that is not BUY or SELL passes', ('HOLD', 'STP', 5.0, 7.72), None, 'neither BUY nor SELL'),
    ('a trigger that is not a number passes', ('SELL', 'STP', float('nan'), 7.72), None, 'not a finite positive number'),
    ('a zero trigger passes', ('SELL', 'TRAIL', 0, 7.72), None, 'not a finite positive number'),
    ('a stop on the right side refused', ('SELL', 'STP', 7.0, 7.72), REFUSED, 'right side of a known market'),
    ('a take-profit on the right side refused', ('BUY', 'LMT', 7.0, 7.72), REFUSED, 'right side of a known market'),
    ('a trail below 100% refused', ('BUY', 'TRAIL', 5.5, None), REFUSED, 'right side of a known market'),
    ('a refusal with no text', ('SELL', 'STP', 50.0, 7.72), '', 'a refusal says why'),
]


@pytest.mark.parametrize('wrong_body, arguments, wrong_answer, contract', TRIGGER, ids=[case[0] for case in TRIGGER])
def test_the_trigger_contract_refuses_the_answer_of_each_wrong_body(wrong_body, arguments, wrong_answer, contract):
    refused_by = _refused_by(protective_trigger_error, wrong_answer, *arguments)
    assert any(contract in message for message in refused_by), (wrong_body, refused_by)
    right = protective_trigger_error(*arguments)
    assert (right is None) != (wrong_answer is None) or wrong_answer == ''
    assert _refused_by(protective_trigger_error, right, *arguments) == []
