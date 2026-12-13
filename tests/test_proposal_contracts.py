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
That is watched from where it would happen - inside the BODY, through the
arguments the body reads (``_Watch``) - because deal has already put the three
back by the time it evaluates a postcondition: a watcher that only the
contracts call passed with ``@deal.has()`` on both functions (review of
2026-12-12).
An argument reports only when it is READ, so it is also watched for the WHOLE
of each call (``_throughout``: the three are looked at before every instruction
the call runs - in the body, in what the body calls, in deal's wrapper). A
patch whose window holds no read of an argument passed the argument watch:
``deal.pure(lambda s: s == 'BUY')(side)`` on a side the body had already
normalised, and a ``@deal.pure`` helper handed the floats the body had already
read (verification of 2026-12-13). The calls it is run over reach every line
of both bodies, of ``_price`` and of ``ExecutionSpec.validate`` - measured by
the same watch, not listed - so a patch is on the path of one of them wherever
in those four it is written.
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
import dis
import inspect
import io
import socket
import sys
import threading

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


def test_nothing_the_module_defines_carries_a_decorator_that_patches():
    """The same, read off the module instead of off two names: no function, no helper and no
    method of ``ExecutionSpec`` or ``TradeProposal`` is wrapped by ``has()`` / ``pure``. A
    decorated helper replaces the three for the length of each call to it, whichever path
    makes that call - including one that no call watched further down takes."""
    def defined_here():
        for name, value in vars(proposal).items():
            if inspect.isclass(value) and value.__module__ == proposal.__name__:
                for member, attribute in vars(value).items():
                    yield f'{name}.{member}', getattr(attribute, '__func__', attribute)
            elif getattr(value, '__module__', None) == proposal.__name__:
                yield name, value

    functions = {name: value for name, value in defined_here() if inspect.isfunction(value)}
    assert {'exit_geometry_errors', 'protective_trigger_error', '_price', '_reaches', 'ExecutionSpec.validate',
            'ExecutionSpec.from_dict', 'ExecutionSpec.to_dict'} <= set(functions)

    def patches(function):
        return any(type(contract).__name__ == 'Has' for contract in deal.introspection.get_contracts(function))

    assert sorted(name for name, function in functions.items() if patches(function)) == []


def _process_wide():
    """The three process-wide objects ``deal.has()`` / ``deal.pure`` replace for as long as a
    function that carries them runs."""
    return sys.stdout, sys.stderr, socket.socket


class _Watch:
    """Arguments that report the state of the process at the moment a function READS them.

    The harm is done while the BODY runs, so that is where a watcher has to stand. deal puts
    back what ``has()`` replaced before it evaluates a postcondition (``unpatch`` in the
    ``finally`` of ``Contracts._run_sync``, the ensures after it), so a watcher that only the
    contracts call sees the three in place whatever the function is decorated with.

    ``side(text)`` is a ``str`` whose ``upper()`` reports: the first thing both bodies do
    with their side, on every path. ``price(number)`` is a ``float`` whose ``>`` reports:
    what ``_price`` and ``ExecutionSpec.validate`` do with every number they are handed, so
    the helper the bodies call is watched from the inside as well. The contracts read the
    same arguments again afterwards, so a report is (was the watched function's own body on
    the stack?, the three objects).
    """

    def __init__(self, function):
        body = inspect.unwrap(function)                 # the function under the deal wrapper
        self._name, self._home = body.__name__, body.__globals__
        self.reports = []
        watch = self

        class Side(str):
            def upper(self):
                watch._report()
                return str.upper(self)

        class Price(float):
            def __gt__(self, other):
                watch._report()
                return float.__gt__(self, other)

        self.side, self.price = Side, Price

    def _report(self):
        frame, in_body = sys._getframe(2), False
        while frame is not None and not in_body:
            # The function itself: a frame of its own module that carries its name (under the
            # mutation runner the bodies generated from it keep its name inside theirs). A
            # contract is a `<lambda>` and deal's wrapper belongs to deal: neither counts.
            in_body = frame.f_globals is self._home and self._name in frame.f_code.co_name
            frame = frame.f_back
        self.reports.append((in_body, _process_wide()))

    def from_the_body(self):
        """What the process looked like each time the BODY read a watched argument."""
        return [state for in_body, state in self.reports if in_body]


class _Unwatched:
    """The same arguments as plain values."""
    side, price = str, float


class _WholeCall:
    """What ``_throughout`` saw of one call."""

    def __init__(self):
        self.answer = None
        self.instants = 0           # instructions looked at
        self.swapped = []           # (function, which of the three) at each instant one of them was another object
        self.ran = {}               # code object -> the offsets of its instructions that ran

    def which(self):
        """Which of ``sys.stdout``, ``sys.stderr``, ``socket.socket`` was another object at some instant."""
        return tuple(any(which[index] for _function, which in self.swapped) for index in range(3))

    def bodies_of(self, function):
        """The code that ran AS ``function``: code of its own file that carries its name (under the
        mutation runner the bodies generated from it keep its name inside theirs). A contract
        is a ``<lambda>`` and deal's wrapper belongs to deal: neither is one."""
        body = inspect.unwrap(function)
        return [code for code in self.ran
                if code.co_filename == body.__code__.co_filename and body.__name__ in code.co_name]


def _throughout(call):
    """Run ``call()`` and look at the process before EVERY instruction it executes.

    ``_Watch`` sees the process at the instants a body reads a watched argument, and at no
    other: a patch around a helper that is handed plain values, or around a comparison of two
    numbers the body has already read, lies between two such instants. Here the interpreter's
    own instrumentation (``sys.monitoring``, the mechanism under ``sys.settrace`` since Python
    3.12) reports each bytecode instruction of each Python function before it runs - of the
    body, of ``_price``, of every contract, of deal's wrapper around them - and at each one
    the three objects are compared with what they were when the call began. A replacement is
    therefore seen wherever its window lies, down to one that opens and closes on a single
    line, provided one instruction of this thread runs inside it. What cannot be seen is a
    replacement made and undone inside ONE C function: nothing a decorator, or a line of
    proposal.py, can do.

    Only this thread's instructions are looked at; the events are switched off and the tool
    id released before the answer is returned, whatever the call did.
    """
    monitoring = sys.monitoring
    tool = next((candidate for candidate in (4, 3, 2, 5) if monitoring.get_tool(candidate) is None), None)
    assert tool is not None, 'every sys.monitoring tool id is taken: the call cannot be watched'
    this_thread, before, seen = threading.get_ident(), _process_wide(), _WholeCall()

    def before_each_instruction(code, offset):
        if threading.get_ident() != this_thread:
            return
        seen.instants += 1
        seen.ran.setdefault(code, set()).add(offset)
        which = (sys.stdout is not before[0], sys.stderr is not before[1], socket.socket is not before[2])
        if True in which:
            seen.swapped.append((code.co_name, which))

    monitoring.use_tool_id(tool, 'test_proposal_contracts: the whole call')
    try:
        monitoring.register_callback(tool, monitoring.events.INSTRUCTION, before_each_instruction)
        monitoring.set_events(tool, monitoring.events.INSTRUCTION)
        try:
            seen.answer = call()
        finally:
            monitoring.set_events(tool, 0)
            monitoring.register_callback(tool, monitoring.events.INSTRUCTION, None)
    finally:
        monitoring.free_tool_id(tool)
    return seen


# The bookkeeping at the entry of a function, for which no instruction event is delivered.
_ENTRY_BOOKKEEPING = ('RESUME', 'MAKE_CELL', 'COPY_FREE_VARS', 'RETURN_GENERATOR')


def _lines(code, offsets=None):
    """The lines of ``code`` that hold an instruction - one of those at ``offsets`` when given."""
    return {instruction.positions.lineno for instruction in dis.get_instructions(code)
            if instruction.opname not in _ENTRY_BOOKKEEPING and instruction.positions.lineno is not None
            and (offsets is None or instruction.offset in offsets)}


def test_calling_them_leaves_the_process_streams_and_sockets_alone(monkeypatch):
    seen = []
    watch = lambda leg, level, upward: (  # noqa: E731
        seen.append((sys.stdout, sys.stderr, socket.socket)) or False)
    before = (sys.stdout, sys.stderr, socket.socket)
    monkeypatch.setattr(proposal, '_reaches', watch)                  # called from inside the contracts
    assert exit_geometry_errors('BUY', 'LIMIT', 10.0, 'STOP_LOSS', stop_loss_price=8.25) == []
    assert protective_trigger_error('SELL', 'TRAIL', 5.5, None) is None
    assert seen and all(state == before for state in seen)
    # That was the process as the CONTRACTS find it - and deal evaluates them only after it has
    # put back whatever has() replaced, so it holds for any decorator (with @deal.has() on both
    # functions everything above this line passed). The same two calls, watched from inside
    # the BODIES, each function by a watch of its own: one of them decorated is enough to fail.
    geometry, trigger = _Watch(exit_geometry_errors), _Watch(protective_trigger_error)
    assert exit_geometry_errors(geometry.side('BUY'), 'LIMIT', geometry.price(10.0), 'STOP_LOSS',
                                stop_loss_price=geometry.price(8.25)) == []
    assert protective_trigger_error(trigger.side('SELL'), 'TRAIL', trigger.price(5.5), None) is None
    for watched in (geometry, trigger):
        assert watched.from_the_body(), 'the body read nothing that was watched: nothing was seen'
        assert all(state == before for state in watched.from_the_body())
    assert _process_wide() == before
    # A watched argument reports when it is read and at no other instant (with a `deal.pure`
    # helper handed plain floats inside a body everything above this line passed). The same two
    # calls with plain arguments, looked at before EVERY instruction they run - body, helper,
    # deal's wrapper, contracts: a patch anywhere in the call is seen.
    for function, call in (
            (exit_geometry_errors,
             lambda: exit_geometry_errors('BUY', 'LIMIT', 10.0, 'STOP_LOSS', stop_loss_price=8.25)),
            (protective_trigger_error, lambda: protective_trigger_error('SELL', 'TRAIL', 5.5, None))):
        whole = _throughout(call)
        assert whole.bodies_of(function), 'the body did not run under the watch: nothing was seen'
        assert whole.swapped == []
    assert _process_wide() == before


# One call for each way out of each body. (A decorator that patches does so for the whole call,
# so one path would catch it; a patch written by hand around part of a body would not be on
# every path.) That the table is complete is measured below: its calls run every line of both
# bodies and of `_price`.
EVERY_WAY_OUT = [
    ('geometry: no exit legs', exit_geometry_errors,
     lambda w: ((w.side('BUY'), 'LIMIT', w.price(10.0), 'NONE'), {})),
    ('geometry: a side that is not BUY or SELL', exit_geometry_errors,
     lambda w: ((w.side('HOLD'), 'LIMIT', w.price(10.0), 'BRACKET'),
                dict(take_profit_price=w.price(12.5), stop_loss_price=w.price(8.25)))),
    ('geometry: a stop on the right side of a limit entry', exit_geometry_errors,
     lambda w: ((w.side('BUY'), 'LIMIT', w.price(10.0), 'STOP_LOSS'), dict(stop_loss_price=w.price(8.25)))),
    ('geometry: a stop through a limit entry', exit_geometry_errors,
     lambda w: ((w.side('SELL'), 'LIMIT', w.price(10.0), 'STOP_LOSS'), dict(stop_loss_price=w.price(5.0)))),
    ('geometry: a bracket around the quote of a market entry', exit_geometry_errors,
     lambda w: ((w.side('BUY'), 'MARKET', None, 'BRACKET'),
                dict(take_profit_price=w.price(12.5), stop_loss_price=w.price(8.25), reference_price=w.price(10.0)))),
    ('geometry: a target through the quote', exit_geometry_errors,
     lambda w: ((w.side('SELL'), 'MARKET', None, 'BRACKET'),
                dict(take_profit_price=w.price(12.0), stop_loss_price=w.price(13.0), reference_price=w.price(10.0)))),
    ('geometry: an inverted bracket and no entry price', exit_geometry_errors,
     lambda w: ((w.side('BUY'), 'MARKET', None, 'BRACKET'),
                dict(take_profit_price=w.price(8.0), stop_loss_price=w.price(12.0)))),
    ('geometry: a trailing percent', exit_geometry_errors,
     lambda w: ((w.side('SELL'), 'LIMIT', w.price(10.0), 'TRAILING_STOP'), dict(trailing_stop_percent=w.price(5.5)))),
    ('geometry: a trailing percent of 100', exit_geometry_errors,
     lambda w: ((w.side('BUY'), 'LIMIT', w.price(10.0), 'TRAILING_STOP'), dict(trailing_stop_percent=w.price(100.0)))),
    ('geometry: a trailing amount at the entry', exit_geometry_errors,
     lambda w: ((w.side('BUY'), 'LIMIT', w.price(10.0), 'TRAILING_STOP'), dict(trailing_stop_amount=w.price(10.0)))),
    # The refusals above are one per REASON; three of them have a line of their own for the
    # other side, which no call above reached - and `_price` has a way out of its own (a value
    # whose comparison raises). A patch written on one of those lines was on no path here.
    ("geometry: a long's stop through a limit entry", exit_geometry_errors,
     lambda w: ((w.side('BUY'), 'LIMIT', w.price(10.0), 'STOP_LOSS'), dict(stop_loss_price=w.price(50.0)))),
    ("geometry: a long's target through a limit entry", exit_geometry_errors,
     lambda w: ((w.side('BUY'), 'LIMIT', w.price(10.0), 'BRACKET'),
                dict(take_profit_price=w.price(9.5), stop_loss_price=w.price(8.25)))),
    ("geometry: a short's inverted bracket and no entry price", exit_geometry_errors,
     lambda w: ((w.side('SELL'), 'MARKET', None, 'BRACKET'),
                dict(take_profit_price=w.price(12.0), stop_loss_price=w.price(8.0)))),
    ('geometry: a stop that cannot be compared', exit_geometry_errors,
     lambda w: ((w.side('BUY'), 'LIMIT', w.price(10.0), 'STOP_LOSS'), dict(stop_loss_price=_Incomparable(5.0)))),
    ('trigger: a side that is not BUY or SELL', protective_trigger_error,
     lambda w: ((w.side('HOLD'), 'STP', w.price(7.0), w.price(7.72)), {})),
    ('trigger: a trigger that is not a number', protective_trigger_error,
     lambda w: ((w.side('SELL'), 'STP', None, w.price(7.72)), {})),
    ('trigger: a trail', protective_trigger_error,
     lambda w: ((w.side('SELL'), 'TRAIL', w.price(5.5), None), {})),
    ('trigger: a trail of 100%', protective_trigger_error,
     lambda w: ((w.side('BUY'), 'TRAIL', w.price(100.0), None), {})),
    ('trigger: an unsupported order type', protective_trigger_error,
     lambda w: ((w.side('SELL'), 'MKT', w.price(5.5), w.price(7.72)), {})),
    ('trigger: no market price', protective_trigger_error,
     lambda w: ((w.side('SELL'), 'STP', w.price(7.0), None), {})),
    ('trigger: a stop below the market', protective_trigger_error,
     lambda w: ((w.side('SELL'), 'STP', w.price(7.0), w.price(7.72)), {})),
    ('trigger: a stop the market has reached', protective_trigger_error,
     lambda w: ((w.side('SELL'), 'STP', w.price(50.0), w.price(7.72)), {})),
    ("trigger: a short's stop the market has reached", protective_trigger_error,
     lambda w: ((w.side('BUY'), 'STP', w.price(7.0), w.price(7.72)), {})),
    ("trigger: a short's take-profit below the market", protective_trigger_error,
     lambda w: ((w.side('BUY'), 'LMT', w.price(7.0), w.price(7.72)), {})),
    ('trigger: a take-profit the market has reached', protective_trigger_error,
     lambda w: ((w.side('SELL'), 'LMT', w.price(7.0), w.price(7.72)), {})),
    ("trigger: a short's take-profit the market has reached", protective_trigger_error,
     lambda w: ((w.side('BUY'), 'LMT', w.price(9.0), w.price(7.72)), {})),
]


@pytest.mark.parametrize('way_out, function, arguments', EVERY_WAY_OUT, ids=[case[0] for case in EVERY_WAY_OUT])
def test_on_every_way_out_the_body_ran_with_the_process_streams_and_sockets_in_place(way_out, function, arguments):
    before = _process_wide()
    watch = _Watch(function)
    args, kwargs = arguments(watch)
    plain_args, plain_kwargs = arguments(_Unwatched)
    # a watched argument is the same argument: the answer does not change
    assert function(*args, **kwargs) == function(*plain_args, **plain_kwargs)
    assert watch.from_the_body(), 'the body read nothing that was watched: nothing was seen'
    assert all(state == before for _in_body, state in watch.reports)
    assert _process_wide() == before
    # ... and for the WHOLE of the call, with plain arguments: before every instruction it runs
    whole = _throughout(lambda: function(*plain_args, **plain_kwargs))
    assert whole.bodies_of(function), 'the body did not run under the watch: nothing was seen'
    assert whole.swapped == []
    assert whole.answer == function(*plain_args, **plain_kwargs)
    assert _process_wide() == before


def test_the_table_runs_every_line_of_both_bodies_and_of_the_helper_they_call():
    """"One call for each way out", measured. The whole-call watch knows which instructions
    ran: between them the calls of the table run every line of ``exit_geometry_errors``, of
    ``protective_trigger_error`` and of ``_price`` that holds an instruction. So a patch
    written anywhere in the three - around a comparison, inside one refusal - is on the path
    of a call that is watched from beginning to end. (Listed by reason, the table had left out
    three refusals that have a line of their own for the other side; a `deal.pure` on one of
    those lines was seen by no test.)"""
    ran = {}
    for _way_out, function, arguments in EVERY_WAY_OUT:
        args, kwargs = arguments(_Unwatched)
        whole = _throughout(lambda: function(*args, **kwargs))
        for body in (exit_geometry_errors, protective_trigger_error, _price):
            for code in whole.bodies_of(body):
                ran.setdefault((body.__name__, code), set()).update(whole.ran[code])
    assert {name for name, _code in ran} == {'exit_geometry_errors', 'protective_trigger_error', '_price'}
    for (name, code), offsets in ran.items():
        never_run = sorted(_lines(code) - _lines(code, offsets))
        assert never_run == [], f'no call of the table runs lines {never_run} of {name}'


def test_the_ways_out_are_all_of_them():
    """The table above reaches every ``return`` of the two bodies: each answer the functions can
    give - accepted, and refused once for each reason there is - is given by one of its calls."""
    answers = {function.__name__: set() for _way_out, function, _arguments in EVERY_WAY_OUT}
    for _way_out, function, arguments in EVERY_WAY_OUT:
        args, kwargs = arguments(_Unwatched)
        answer = function(*args, **kwargs)               # a list of reasons, or one reason, or none
        reasons = answer if isinstance(answer, list) else [answer] if answer else []
        answers[function.__name__].add(' '.join(reasons) or None)
    geometry, trigger = answers['exit_geometry_errors'], answers['protective_trigger_error']
    assert None in geometry and None in trigger
    for reason in ('stop_loss_price', 'take_profit_price', 'bracket is inverted', 'trailing_stop_percent',
                   'trailing_stop_amount'):
        assert any(reason in answer for answer in geometry - {None}), reason
    for reason in ('action must be', 'finite positive number', 'trailing percent', 'unsupported protective order type',
                   'no current market price', 'SELL stop', 'BUY stop', 'SELL take-profit', 'BUY take-profit'):
        assert any(reason in answer for answer in trigger - {None}), reason


def test_validating_a_spec_leaves_them_alone_as_well():
    """``propose`` and the server reach the geometry through ``ExecutionSpec.validate``, which
    reads every price itself before it asks. Watched the same way: with the method on the
    stack, whoever is reading."""
    before = _process_wide()
    watch = _Watch(ExecutionSpec.validate)
    prices = dict(limit_price=10.0, take_profit_price=12.5, stop_loss_price=8.25)
    watched = ExecutionSpec(order_type='LIMIT', exit_type='BRACKET',
                            **{name: watch.price(value) for name, value in prices.items()})
    plain = ExecutionSpec(order_type='LIMIT', exit_type='BRACKET', **prices)
    assert watched.validate(action=watch.side('BUY'), reference_price=watch.price(10.0)) == []
    refused_for_a_sell = watched.validate(action=watch.side('SELL'))
    assert refused_for_a_sell and refused_for_a_sell == plain.validate(action='SELL')
    from_the_body = watch.from_the_body()
    assert len(from_the_body) >= 2 * (len(prices) + 1)       # every price and the side, on both calls
    assert all(state == before for _in_body, state in watch.reports)
    assert _process_wide() == before
    # ... and for the whole of both calls, the method and the geometry it asks. (Every way
    # through the method is walked like this further down, beside the table of its refusals.)
    for side in ('BUY', 'SELL'):
        whole = _throughout(lambda: plain.validate(action=side, reference_price=10.0))
        assert whole.bodies_of(ExecutionSpec.validate) and whole.bodies_of(exit_geometry_errors)
        assert whole.swapped == []
    assert _process_wide() == before


# The watch itself, shown to see what it is there to see. `carrier` does what both bodies do
# first - normalise its side, hand a number to `_price` - under each decorator in turn.
WHAT_A_DECORATOR_REPLACES = [
    # (the decorator, is sys.stdout / sys.stderr / socket.socket another object while the body runs?)
    ('has()', deal.has(), (True, True, True)),
    ('pure', deal.pure, (True, True, True)),
    ("has('stdout')", deal.has('stdout'), (False, True, True)),
    ("has('network')", deal.has('network'), (True, True, False)),
    ('ensure', deal.ensure(lambda _: _.result is not None), (False, False, False)),
]


@pytest.mark.parametrize('decorate, replaced', [case[1:] for case in WHAT_A_DECORATOR_REPLACES],
                         ids=[case[0] for case in WHAT_A_DECORATOR_REPLACES])
def test_the_watch_reports_what_a_decorator_does_to_the_process_while_a_body_runs(decorate, replaced):
    """A test that watches for a harm has to be shown the harm once. Under ``has()`` and
    ``pure`` the body sees all three replaced - while it reads its side, and again inside
    ``_price`` - and a marker that permits one of them leaves that one; under ``ensure``,
    which is all the two functions carry, nothing is. Either way deal has put everything back
    when the call ends, which is why looking afterwards (or from a postcondition) shows
    nothing."""
    def carrier(action, value):
        return (action or '').upper(), _price(value)

    decorated = decorate(carrier)
    watch, before = _Watch(decorated), _process_wide()
    assert decorated(watch.side('buy'), watch.price(8.25)) == ('BUY', 8.25)
    from_the_body = watch.from_the_body()
    assert len(from_the_body) == 2                             # its side, then the number inside _price
    for state in from_the_body:
        assert tuple(now is not was for now, was in zip(state, before)) == replaced
    assert _process_wide() == before


@pytest.mark.parametrize('decorate, replaced', [case[1:] for case in WHAT_A_DECORATOR_REPLACES],
                         ids=[case[0] for case in WHAT_A_DECORATOR_REPLACES])
def test_the_whole_call_watch_reports_it_too_and_needs_no_watched_argument(decorate, replaced):
    """The same five decorators and the same carrier, called with PLAIN values and looked at
    before every instruction: which of the three is another object at some instant."""
    def carrier(action, value):
        return (action or '').upper(), _price(value)

    decorated = decorate(carrier)
    before = _process_wide()
    whole = _throughout(lambda: decorated('buy', 8.25))
    assert whole.answer == ('BUY', 8.25)
    assert whole.which() == replaced
    assert bool(whole.swapped) is (True in replaced)
    assert _process_wide() == before


# Where the argument watch is blind. Each of these does what both bodies do with their
# arguments - normalise the side, hand the number to `_price` - and, at a point where it reads
# neither, replaces something for a while.
_QUIET = io.StringIO()


def _pure_on_a_value_the_body_has_already_read(action, value):
    side = (action or '').upper()
    long_entry = deal.pure(lambda normalised: normalised == 'BUY')(side)
    return long_entry, _price(value)


@deal.pure
def _at_or_beyond(leg, level, upward):
    """A helper in the older kernel's style."""
    return leg >= level if upward else leg <= level


def _a_pure_helper_handed_plain_floats(action, value):
    side = (action or '').upper()
    stop = _price(value)                    # a plain float from here on
    return side == 'BUY' and _at_or_beyond(stop, 10.0, False), stop


def _a_swap_written_by_hand_around_one_comparison(action, value):
    side = (action or '').upper()
    held, sys.stdout = sys.stdout, _QUIET
    long_entry = side == 'BUY'              # calls nothing: no call or return falls inside the swap
    sys.stdout = held
    return long_entry, _price(value)


def _the_same_swap_on_a_single_line(action, value):
    side = (action or '').upper()
    held = sys.stdout; sys.stdout = _QUIET; long_entry = side == 'BUY'; sys.stdout = held    # noqa: E702
    return long_entry, _price(value)


WHERE_NO_ARGUMENT_IS_READ = [
    # (a body, which of sys.stdout / sys.stderr / socket.socket it replaces for a while)
    (_pure_on_a_value_the_body_has_already_read, (True, True, True)),
    (_a_pure_helper_handed_plain_floats, (True, True, True)),
    (_a_swap_written_by_hand_around_one_comparison, (True, False, False)),
    (_the_same_swap_on_a_single_line, (True, False, False)),
]


@pytest.mark.parametrize('body, replaced', WHERE_NO_ARGUMENT_IS_READ,
                         ids=[case[0].__name__.lstrip('_') for case in WHERE_NO_ARGUMENT_IS_READ])
def test_a_patch_that_holds_no_read_of_an_argument_is_seen_over_the_whole_call_and_only_there(body, replaced):
    """Why there are two watches. The first two are the changes to proposal.py that passed
    every test while each call that reached them ran with all three replaced (verification of
    2026-12-13); the last two are what a watch that looks only when a function is entered or
    left would still miss - nothing is called inside the swap, and in the last not even a new
    line begins. Through its arguments each body is seen reading both of them with the three
    in place. Before every instruction, it is not."""
    before = _process_wide()
    watch = _Watch(body)
    assert body(watch.side('buy'), watch.price(8.25)) == (True, 8.25)
    assert len(watch.from_the_body()) == 2                     # its side, then the number inside _price
    assert all(state == before for state in watch.from_the_body())

    whole = _throughout(lambda: body('buy', 8.25))
    assert whole.answer == (True, 8.25)
    assert whole.which() == replaced
    assert _process_wide() == before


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


# ---------------------------------------------------------------------------
# every way through ExecutionSpec.validate, watched for the whole call
# ---------------------------------------------------------------------------
#
# `propose` and the server reach the two functions through this method, and it reads every
# field itself before it asks. One call above watches it (a bracket, for a BUY and for a
# SELL): a helper in the kernel's older style - `@deal.pure` - used on one of its refusals, or
# to tell whether a value is a price, would run on a path nothing watched.

_BRACKET_AT_10 = dict(order_type='LIMIT', limit_price=10.0, exit_type='BRACKET', take_profit_price=12.5,
                      stop_loss_price=8.25)

EVERY_WAY_THROUGH_VALIDATE = (
    # each structural refusal there is, asked without a side and with one
    [(f'{refusal[:48]} [{side}]', fields, side) for fields, refusal in WORDING for side in (None, 'BUY')]
    + [
        ('a price whose comparison raises', dict(exit_type='STOP_LOSS', stop_loss_price=_Incomparable(5.0)), 'SELL'),
        ('a market order with no legs', {}, 'SELL'),
        ('a bracket, no side given', _BRACKET_AT_10, None),
        ('a bracket the right way round for a BUY', _BRACKET_AT_10, 'BUY'),
        ('the same bracket, refused for a SELL', _BRACKET_AT_10, 'SELL'),
        ('a market stop-loss judged against the quote', dict(exit_type='STOP_LOSS', stop_loss_price=8.25), 'BUY'),
        ('a trailing percent', dict(order_type='LIMIT', limit_price=10.0, exit_type='TRAILING_STOP',
                                    trailing_stop_percent=5.5), 'SELL'),
        ('good till a date', dict(order_type='LIMIT', limit_price=10.0, tif='GTD',
                                  good_till_date='20261218 16:00:00 US/Eastern'), 'BUY'),
    ])


@pytest.mark.parametrize('label, fields, side', EVERY_WAY_THROUGH_VALIDATE,
                         ids=[case[0] for case in EVERY_WAY_THROUGH_VALIDATE])
def test_on_every_way_through_validate_the_process_streams_and_sockets_are_in_place_throughout(label, fields, side):
    before = _process_wide()
    spec = ExecutionSpec(**fields)
    whole = _throughout(lambda: spec.validate(action=side, reference_price=10.0))
    assert whole.bodies_of(ExecutionSpec.validate), 'the method did not run under the watch: nothing was seen'
    assert whole.swapped == []
    assert whole.answer == spec.validate(action=side, reference_price=10.0)
    assert _process_wide() == before


def test_those_calls_run_every_line_of_validate_and_reach_the_geometry():
    """The table above, measured like the one of the two bodies: every line of the method that
    holds an instruction is run by one of its calls, and the calls that pass the structural
    rules with a side go on into ``exit_geometry_errors``."""
    ran, asked_the_geometry = {}, 0
    for _label, fields, side in EVERY_WAY_THROUGH_VALIDATE:
        spec = ExecutionSpec(**fields)
        whole = _throughout(lambda: spec.validate(action=side, reference_price=10.0))
        for code in whole.bodies_of(ExecutionSpec.validate):
            ran.setdefault(code, set()).update(whole.ran[code])
        asked_the_geometry += bool(whole.bodies_of(exit_geometry_errors))
    assert ran and asked_the_geometry >= 5
    for code, offsets in ran.items():
        never_run = sorted(_lines(code) - _lines(code, offsets))
        assert never_run == [], f'no call of the table runs lines {never_run} of ExecutionSpec.validate'
