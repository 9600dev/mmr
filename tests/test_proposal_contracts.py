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
And no postcondition reads an argument the body did not read on that call, so
a contract cannot raise where the function did not: shown below with a price
that fails the test the moment anything compares it.

The last sections are what the first mutation pass over proposal.py
(2026-12-10) still found free once the spec files were in: that an order with
nothing to judge is answered before any price is read, the text of the refusal
for an unreadable trigger, and - for ``ExecutionSpec.validate``, which the
standing pass cannot mutate (it skips a decorated class) and which was
measured in a scratch copy - the wording of each structural refusal and the
value that cannot be compared.
"""
import socket
import sys

import deal
import pytest

from trader.trading import proposal
from trader.trading.proposal import ExecutionSpec, _price, exit_geometry_errors, protective_trigger_error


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


# ---------------------------------------------------------------------------
# neither the body nor a contract reads an argument the call has no use for
# ---------------------------------------------------------------------------

class _Unread(float):
    """A price that fails the test the moment anything compares it."""

    def _read(self, other):
        raise AssertionError('a price was read that this call has no use for')

    __lt__ = __le__ = __gt__ = __ge__ = _read


UNREAD = _Unread(5.0)


def test_the_marker_price_does_fail_a_call_that_reads_it():
    with pytest.raises(AssertionError, match='no use for'):
        exit_geometry_errors('BUY', 'LIMIT', UNREAD, 'STOP_LOSS', stop_loss_price=8.25)
    with pytest.raises(AssertionError, match='no use for'):
        protective_trigger_error('SELL', 'STP', 7.0, UNREAD)


@pytest.mark.parametrize('action, exit_type', [
    ('BUY', 'NONE'), ('SELL', 'NONE'), ('BUY', ''), ('SELL', ''), ('BUY', None), ('SELL', None),
    ('HOLD', 'BRACKET'), ('', 'STOP_LOSS'), (None, 'TRAILING_STOP'),
])
def test_an_order_with_nothing_to_judge_is_answered_without_reading_a_price(action, exit_type):
    """No exit legs, or a side that is not BUY or SELL: there is nothing to judge, so neither
    the body nor a postcondition looks at a price. An order that carries no legs cannot be
    refused - or fail - for what its price fields hold."""
    assert exit_geometry_errors(action, 'LIMIT', UNREAD, exit_type, UNREAD, UNREAD, UNREAD, UNREAD, UNREAD) == []


def test_only_a_limit_entry_has_its_limit_read_and_only_a_trailing_stop_its_distance():
    assert exit_geometry_errors('BUY', 'MARKET', UNREAD, 'STOP_LOSS', stop_loss_price=8.25,
                                trailing_stop_percent=UNREAD, trailing_stop_amount=UNREAD,
                                reference_price=10.0) == []
    refused = exit_geometry_errors('SELL', 'MARKET', UNREAD, 'BRACKET', take_profit_price=12.5,
                                   stop_loss_price=8.25, trailing_stop_percent=UNREAD,
                                   trailing_stop_amount=UNREAD)
    assert len(refused) == 1 and 'inverted' in refused[0]


@pytest.mark.parametrize('arguments, answer', [
    (('HOLD', 'STP', UNREAD, UNREAD), "action must be BUY or SELL, got 'HOLD'"),
    (('SELL', 'TRAIL', 5.5, UNREAD), None),
    (('BUY', 'TRAIL', 100.0, UNREAD), 'trailing percent 100 must be below 100 — a trail that wide can never trigger'),
    (('SELL', 'MKT', 5.5, UNREAD), "unsupported protective order type 'MKT'"),
    (('SELL', 'STP', None, UNREAD), 'STP value must be a finite positive number, got None'),
])
def test_a_trigger_judged_without_the_market_never_reads_it(arguments, answer):
    assert protective_trigger_error(*arguments) == answer


# ---------------------------------------------------------------------------
# what a refusal says, where no other test read it
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('order_type, named', [('STP', 'STP'), ('lmt', 'LMT'), ('Trail', 'TRAIL'), ('', ''), (None, '')])
def test_the_refusal_of_an_unreadable_trigger_names_the_type_it_was_given_and_nothing_else(order_type, named):
    assert protective_trigger_error('SELL', order_type, float('nan'), 7.72) == (
        f'{named} value must be a finite positive number, got nan')


WORDING = [
    (dict(order_type='STOP'), "unsupported order_type 'STOP'"),
    (dict(exit_type='OCO'), "unsupported exit_type 'OCO'"),
    (dict(tif='DAYS'), "unsupported time in force 'DAYS'"),
    (dict(tif='GTD'), 'GTD requires good_till_date'),
    (dict(outside_rth='yes'), 'outside_rth must be a boolean'),
    (dict(allow_overnight=1), 'allow_overnight must be a boolean'),
    (dict(order_type='LIMIT', limit_price=0), 'limit_price must be finite and positive'),
    (dict(take_profit_price=float('nan')), 'take_profit_price must be finite and positive'),
    (dict(stop_loss_price=-1.0), 'stop_loss_price must be finite and positive'),
    (dict(trailing_stop_percent=True), 'trailing_stop_percent must be finite and positive'),
    (dict(trailing_stop_amount=float('inf')), 'trailing_stop_amount must be finite and positive'),
    (dict(trailing_stop_percent=5.5, trailing_stop_amount=1.25), 'specify only one trailing stop distance'),
    (dict(order_type='LIMIT'), 'LIMIT order requires limit_price'),
    (dict(exit_type='BRACKET', stop_loss_price=8.25), 'BRACKET exit requires take_profit_price'),
    (dict(exit_type='BRACKET', take_profit_price=12.5), 'BRACKET exit requires stop_loss_price'),
    (dict(exit_type='STOP_LOSS'), 'STOP_LOSS exit requires stop_loss_price'),
    (dict(order_type='LIMIT', limit_price=10.0, exit_type='TRAILING_STOP'),
     'TRAILING_STOP exit requires trailing_stop_percent or trailing_stop_amount'),
    (dict(exit_type='TRAILING_STOP', trailing_stop_percent=5.5),
     'TRAILING_STOP exit cannot be attached to a MARKET order (IB requires LIMIT or STOP-LIMIT parent)'),
]


@pytest.mark.parametrize('fields, refusal', WORDING, ids=[case[1][:48] for case in WORDING])
def test_a_spec_that_breaks_one_rule_is_refused_once_in_these_words(fields, refusal):
    """What `mmr propose` prints and the server returns. One broken rule, one refusal, and
    the same answer with a side (the legs are only judged on a structurally valid spec)."""
    assert ExecutionSpec(**fields).validate() == [refusal]
    assert ExecutionSpec(**fields).validate(action='BUY', reference_price=10.0) == [refusal]


class _Incomparable(float):
    """A number that cannot be ordered against another (the comparison raises TypeError)."""

    def _refuse(self, other):
        raise TypeError('this value has no order')

    __lt__ = __le__ = __gt__ = __ge__ = _refuse


def test_a_value_that_cannot_be_compared_is_not_a_price():
    """The readers answer "not a finite positive number" for a value whose comparison raises;
    they neither let the exception out nor let the value through."""
    odd = _Incomparable(5.0)
    assert _price(odd) is None
    assert ExecutionSpec(exit_type='STOP_LOSS', stop_loss_price=odd).validate() == [
        'stop_loss_price must be finite and positive']
    assert exit_geometry_errors('BUY', 'LIMIT', 10.0, 'STOP_LOSS', stop_loss_price=odd) == []
    assert protective_trigger_error('SELL', 'STP', odd, 7.72) == (
        f'STP value must be a finite positive number, got {odd!r}')
