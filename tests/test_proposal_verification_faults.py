"""A proposal whose verification does not finish authorises nothing - a fault table.

With ``require_proposal_approval`` on, ``TraderServiceApi.place_expressive_order``
verifies the proposal a request names inside one ``try``: it reads the row,
compares, values an amount-sized order, and judges the proposal's age.
``allow_open`` is assigned from the match in the MIDDLE of that block, before
the age is judged, and until the fix of BUG-59a the ``except`` arm only
reworded the reason - so anything that raised after the match left the opening
authorised. One input was known to do it (a time to live that is not a
timedelta). The arm now withholds the authority, and this file states the rule
the arm exists for, for the whole block instead of for that one input:

    for EVERY statement inside the ``try`` that can raise, and for each of
    several kinds of exception, a request for exactly the approved order
    * opens nothing: an opening is refused, and of a crossing order only the
      reduction is placed;
    * still closes: the reduction it owes is placed, as the exit it is.

The table is complete by construction: ``test_the_table_covers_the_block``
reads the handler's source and fails if the block contains a call, an import
or a raise that no row faults.

Everything runs through the real handler, ``Trader`` (durable intent journal),
splitter, risk gate and placement chokepoint, and the real ``ProposalStore``
on a temporary database (the harness of ``tests/test_proposal_match_wiring.py``).
"""
import ast
import asyncio
import contextlib
import datetime as dt
import inspect
import sys
import textwrap
from types import SimpleNamespace
from unittest import mock

import pytest

import trader.trading
from test_proposal_match_wiring import (
    DAY, NOW, UNVERIFIED, _approval_trader, _clock, _close, _proposal, _sent, _store, _wire)
from trader.data import proposal_expiry
from trader.data.event_store import EventType
from trader.data.proposal_store import ProposalStore
from trader.messaging import trader_service_api
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import proposal_authorization as authorization
from trader.trading.trading_runtime import Trader


# --------------------------------------------------------------------------- the faults
#
# Each raises ``error`` at one statement of the verification block and records that it did.
# A fault is armed only around the handler call; whatever the placement path does afterwards
# with the same function gets the real one.

@contextlib.contextmanager
def _importing(module, attribute=None):
    """``from <module> import ...`` inside the handler fails with an ImportError."""
    with mock.patch.dict(sys.modules, {module if attribute is None else f'{module}.{attribute}': None}):
        if attribute is None:
            yield
            return
        package = sys.modules[module]
        held = getattr(package, attribute)
        delattr(package, attribute)             # `from package import submodule` looks here first
        try:
            yield
        finally:
            setattr(package, attribute, held)


def _raising(error, hits, name):
    def fault(*arguments, **keywords):
        hits.append(name)
        raise error
    return fault


def _raising_on_call(number, real, error, hits, name):
    """``real``, except that its ``number``-th call raises."""
    calls = []

    def fault(*arguments, **keywords):
        calls.append(arguments)
        if len(calls) == number:
            hits.append(name)
            raise error
        return real(*arguments, **keywords)
    return fault


def _could_not_be_compared(error, hits, name):
    """The comparison agrees up to a condition it could not evaluate, and hands back what that
    condition raised - which the handler raises in its turn."""
    compare = authorization.compare

    def fault(*arguments, **keywords):
        hits.append(name)
        return compare(*arguments, **keywords)._replace(could_not_verify=error)
    return fault


class _Clock:
    """``dt`` as the handler sees it, with a ``datetime.now`` that raises."""
    timedelta = dt.timedelta

    def __init__(self, error, hits, name):
        self.datetime = SimpleNamespace(now=_raising(error, hits, name))


def _fault(site, error, trader, hits):
    """The context manager that makes ``site`` raise ``error`` while the handler runs."""
    if site == 'import of the proposal store':
        return _importing('trader.data.proposal_store')
    if site == 'import of the match':
        return _importing('trader.trading', 'proposal_authorization')
    if site == 'import of the age rule':
        return _importing('trader.data.proposal_expiry')
    if site == 'the store is opened':
        return mock.patch.object(ProposalStore, '__init__', _raising(error, hits, site))
    if site == 'the row is read':
        return mock.patch.object(ProposalStore, 'get', _raising(error, hits, site))
    if site == 'the request is compared with the row':
        return mock.patch.object(authorization, 'compare', _raising(error, hits, site))
    if site == 'a condition could not be evaluated':
        return mock.patch.object(authorization, 'compare', _could_not_be_compared(error, hits, site))
    if site == 'is a valuation needed':
        return mock.patch.object(authorization, 'budget_valuation_needed', _raising(error, hits, site))
    if site == 'the order is valued':
        async def no_valuation(*arguments, **keywords):
            hits.append(site)
            raise error
        return mock.patch.object(trader, '_tier_notional', no_valuation)
    if site == 'the price of a currency pair is asked for':
        # (By this handler: the placement behind it asks as well, in its own time.)
        return mock.patch.object(trader, '_learn_the_price_of_a_pair', _raising_on_call(
            1, trader._learn_the_price_of_a_pair, error, hits, site))
    if site == 'the order may be valued at it':
        return mock.patch.object(trader, '_priced_by_its_pair', _raising_on_call(
            1, trader._priced_by_its_pair, error, hits, site))
    if site == 'the valuation is recorded':
        return mock.patch.object(authorization, 'BaseValue', _raising(error, hits, site))
    if site == 'the size is judged':
        return mock.patch.object(authorization, 'sized_as_approved', _raising(error, hits, site))
    if site == 'the match is decided':
        return mock.patch.object(authorization, 'proposal_authorizes', _raising_on_call(
            1, authorization.proposal_authorizes, error, hits, site))
    if site == 'the time to live is read':
        return mock.patch.object(Trader, 'proposal_ttl', new_callable=mock.PropertyMock, create=True,
                                 side_effect=_raising(error, hits, site))
    if site == 'the clock is read':
        return mock.patch.object(trader_service_api, 'dt', _Clock(error, hits, site))
    if site == 'the age is judged':
        return mock.patch.object(proposal_expiry, 'is_expired', _raising(error, hits, site))
    if site == 'the age verdict is decided':
        return mock.patch.object(authorization, 'proposal_authorizes', _raising_on_call(
            2, authorization.proposal_authorizes, error, hits, site))
    if site == 'the refusal of an old proposal is worded':
        return mock.patch.object(proposal_expiry, 'describe_ttl', _raising(error, hits, site))
    raise AssertionError(f'no fault for {site!r}')


# site -> (what it is in the handler's source, the setting it needs, is it AFTER allow_open was assigned)
#
# 'amount': reached only for a proposal sized by an amount. 'expired': reached only for a
# proposal older than its time to live (the opening is refused there with or without a fault).
_SITES = {
    'import of the proposal store': ('import trader.data.proposal_store', 'quantity', False),
    'import of the match': ('import trader.trading', 'quantity', False),
    'the store is opened': ('ProposalStore', 'quantity', False),
    'the row is read': ('asyncio.to_thread', 'quantity', False),
    'the request is compared with the row': ('authorization.compare', 'quantity', False),
    'a condition could not be evaluated': ('raise', 'quantity', False),
    'is a valuation needed': ('authorization.budget_valuation_needed', 'quantity', False),
    'the price of a currency pair is asked for': ('self.trader._learn_the_price_of_a_pair', 'amount', False),
    'the order may be valued at it': ('self.trader._priced_by_its_pair', 'amount', False),
    'the order is valued': ('self.trader._tier_notional', 'amount', False),
    'the valuation is recorded': ('authorization.BaseValue', 'amount', False),
    'the size is judged': ('authorization.sized_as_approved', 'quantity', False),
    'the match is decided': ('authorization.proposal_authorizes', 'quantity', False),
    # allow_open = matches: from here on the block used to leave the opening authorised.
    'import of the age rule': ('import trader.data.proposal_expiry', 'quantity', True),
    # A plain attribute read since BUG-350 (it was getattr(..., None), which answered None
    # for a trader that has no such attribute: "proposals never expire").
    'the time to live is read': ('self.trader.proposal_ttl', 'quantity', True),
    'the clock is read': ('dt.datetime.now', 'quantity', True),
    'the age is judged': ('is_expired', 'quantity', True),
    'the age verdict is decided': ('authorization.proposal_authorizes', 'quantity', True),
    'the refusal of an old proposal is worded': ('describe_ttl', 'expired', True),
}

_ERRORS = {
    'RuntimeError': RuntimeError('the fault'),
    'ValueError': ValueError('the fault'),
    'TypeError': TypeError('the fault'),
    'KeyError': KeyError('the fault'),
    'AttributeError': AttributeError('the fault'),
    'OSError': OSError('the fault'),
    'ZeroDivisionError': ZeroDivisionError('the fault'),
    'AssertionError': AssertionError('the fault'),            # what a broken deal contract raises
    'TimeoutError': asyncio.TimeoutError('the fault'),
}


def _rows():
    for site in _SITES:
        if site.startswith('import of'):
            yield site, 'ImportError'                          # what a failed import raises
            continue
        for kind in _ERRORS:
            # ('the time to live is read', 'AttributeError') was the one cell left out, on
            # purpose: getattr(trader, 'proposal_ttl', None) answered None for it. The limit
            # is read by plain attribute access now (BUG-350), and the cell is a row.
            yield site, kind


_ROWS = list(_rows())


def test_the_table_covers_the_block():
    """Every call, import and raise inside the handler's ``try`` has a row, on the side of
    ``allow_open = matches`` the table says it is on. A statement added to the block arrives
    with its fault, or this fails."""
    handler = ast.parse(textwrap.dedent(inspect.getsource(TraderServiceApi.place_expressive_order)))
    block, = [node for node in ast.walk(handler) if isinstance(node, ast.Try)]
    assert [ast.unparse(arm.type) for arm in block.handlers] == ['Exception']
    # The block assigns the authority from the match in its middle - the reason the except arm
    # has to withhold it - and nowhere else hands it out.
    granted = [node.lineno for node in ast.walk(block) if isinstance(node, ast.Assign)
               and [ast.unparse(target) for target in node.targets] == ['allow_open']
               and ast.unparse(node.value) != 'False']
    assert len(granted) == 1
    in_the_block = set()
    for statement in block.body:
        for node in ast.walk(statement):
            if isinstance(node, ast.Call):
                in_the_block.add((ast.unparse(node.func), node.lineno > granted[0]))
            elif isinstance(node, ast.ImportFrom):
                in_the_block.add((f'import {node.module}', node.lineno > granted[0]))
            elif isinstance(node, ast.Raise):
                in_the_block.add(('raise', node.lineno > granted[0]))
            elif isinstance(node, ast.Attribute) and ast.unparse(node) == 'self.trader.proposal_ttl':
                # The age limit is read as a plain attribute: a read that can raise, and no call.
                in_the_block.add((ast.unparse(node), node.lineno > granted[0]))
    assert in_the_block == {(source, after) for source, _, after in _SITES.values()}


# --------------------------------------------------------------------------- the requests

# name -> (shares held, side of the approved 7-share order, what must reach the broker under a fault)
_REQUESTS = {
    'an open': (0, 'BUY', []),
    'a crossing order': (5, 'SELL', [(100, 'SELL', 5.0, 'LMT')]),
    'an exit': (100, 'SELL', [(100, 'SELL', 7.0, 'LMT')]),
}
_UNFAULTED = {
    'an open': [(100, 'BUY', 7.0, 'LMT')],
    'a crossing order': [(100, 'SELL', 5.0, 'LMT'), (100, 'SELL', 2.0, 'LMT')],
    'an exit': [(100, 'SELL', 7.0, 'LMT')],
}


def _approved_request(directory, request, setting):
    """A trader holding what ``request`` needs, and exactly the approved order on the wire."""
    held, side, _ = _REQUESTS[request]
    trader = _approval_trader(directory, held=held)
    proposal = _proposal(side, quantity=None, amount=70.0) if setting == 'amount' else _proposal(side)
    pid = _store(trader, proposal, age=dt.timedelta(days=35) if setting == 'expired' else None)
    trader.proposal_ttl = DAY if setting == 'expired' else None
    return trader, _wire(pid, proposal)


def _stamped_exits(trader):
    return [bool(event.metadata.get('exit_class')) for event in trader.event_store.events
            if event.event_type == EventType.ORDER_SUBMITTED]


@pytest.mark.asyncio
@pytest.mark.parametrize('request_name', sorted(_REQUESTS))
@pytest.mark.parametrize('setting', ['quantity', 'amount'])
async def test_control_the_approved_order_is_placed_whole_when_nothing_fails(tmp_path, request_name, setting):
    """What gives the table its meaning: unfaulted, the opening shares of these very requests
    reach the broker."""
    trader, wire = _approved_request(tmp_path, request_name, setting)
    try:
        with _clock(NOW):
            result = await TraderServiceApi(trader).place_expressive_order(**wire)
        assert result.is_success(), result.error
        assert _sent(trader) == _UNFAULTED[request_name]
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('request_name', sorted(_REQUESTS))
@pytest.mark.parametrize('site,kind', _ROWS, ids=[f'{site}: {kind}' for site, kind in _ROWS])
async def test_a_verification_that_does_not_finish_opens_nothing_and_still_closes(
        tmp_path, site, kind, request_name):
    _, setting, _ = _SITES[site]
    _, _, placed = _REQUESTS[request_name]
    trader, wire = _approved_request(tmp_path, request_name, setting)
    error, hits = _ERRORS.get(kind), []
    try:
        with _clock(NOW), _fault(site, error, trader, hits):
            result = await TraderServiceApi(trader).place_expressive_order(**wire)

        if not site.startswith('import of'):
            assert hits == [site], f'the fault at {site!r} was not reached: the row proves nothing'
        assert _sent(trader) == placed, (
            f'{site} raised {kind}: {request_name} put {_sent(trader)} at the broker, not {placed}')
        if request_name == 'an open':
            assert not result.is_success()
            assert str(result.error).startswith(UNVERIFIED), result.error
            assert trader.client.subscribe_place_order.await_count == 0
        elif request_name == 'a crossing order':
            # The reduction it owes is placed, stamped the exit it is; the two shares that
            # would open a short are refused, and the reply says both.
            assert _stamped_exits(trader) == [True]
            assert not result.is_success() and str(result.error).startswith('PARTIAL'), result.error
            assert (result.obj['opening']['status'], result.obj['opening']['quantity']) == ('REJECTED', 2.0)
            assert result.obj['reduction']['status'] == 'SUBMITTED'
        else:
            assert _stamped_exits(trader) == [True]
            assert result.is_success(), result.error
    finally:
        _close(trader)


# --------------------------------------------------------------------------- BUG-350: no age limit at all
#
# The fault above makes the READ raise. This is the object the defect was about: a trader
# that has no ``proposal_ttl`` attribute. The constructor always sets one, so no running
# trader is such an object; the handler read it with a fallback of None, and None is what
# ``is_expired`` takes for "expiry switched off" - an approved proposal of any age opened.

def test_the_block_reads_the_age_limit_without_a_fallback():
    """The read is ``self.trader.proposal_ttl`` and nothing softer: no getattr, in the block
    or anywhere in the handler, names the limit."""
    handler = ast.parse(textwrap.dedent(inspect.getsource(TraderServiceApi.place_expressive_order)))
    softened = [ast.unparse(node) for node in ast.walk(handler)
                if isinstance(node, ast.Call) and ast.unparse(node.func) in ('getattr', 'hasattr')
                and any(isinstance(argument, ast.Constant) and argument.value == 'proposal_ttl'
                        for argument in node.args)]
    assert softened == []


@pytest.mark.asyncio
@pytest.mark.parametrize('request_name', sorted(_REQUESTS))
@pytest.mark.parametrize('age', [dt.timedelta(hours=1), dt.timedelta(days=35)], ids=['an hour old', '35 days old'])
async def test_a_trader_with_no_age_limit_at_all_opens_nothing_and_still_closes(tmp_path, request_name, age):
    """An opening is refused ("could not be verified"), whatever the proposal's age; an exit
    is placed; of a crossing order the reduction is placed and the opening part refused."""
    held, side, placed = _REQUESTS[request_name]
    trader = _approval_trader(tmp_path, held=held)
    proposal = _proposal(side)
    pid = _store(trader, proposal, age=age)
    del trader.proposal_ttl
    assert not hasattr(trader, 'proposal_ttl')
    try:
        with _clock(NOW):
            result = await TraderServiceApi(trader).place_expressive_order(**_wire(pid, proposal))
        assert _sent(trader) == placed
        if request_name == 'an open':
            assert not result.is_success() and str(result.error).startswith(UNVERIFIED), result.error
            assert 'proposal_ttl' in str(result.error)
            assert trader.client.subscribe_place_order.await_count == 0
        elif request_name == 'a crossing order':
            assert _stamped_exits(trader) == [True]
            assert not result.is_success() and str(result.error).startswith('PARTIAL'), result.error
            assert (result.obj['opening']['status'], result.obj['opening']['quantity']) == ('REJECTED', 2.0)
            assert result.obj['reduction']['status'] == 'SUBMITTED'
        else:
            assert _stamped_exits(trader) == [True]
            assert result.is_success(), result.error
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('hours,opens', [(0, True), (-1, True), (24, False)],
                         ids=['0 hours: expiry off', 'a negative number: expiry off', '24 hours'])
async def test_an_explicit_off_keeps_its_meaning(tmp_path, hours, opens):
    """A limit of 0 hours is the documented way to switch expiry off: the constructor holds
    it as None, and under it a 35-day-old approved proposal still opens. (24 hours is the
    control: the same proposal is refused for its age.)"""
    trader = _approval_trader(tmp_path)
    proposal = _proposal('BUY')
    pid = _store(trader, proposal, age=dt.timedelta(days=35))
    trader.proposal_ttl = proposal_expiry.proposal_ttl(hours)
    assert (trader.proposal_ttl is None) == opens
    try:
        with _clock(NOW):
            result = await TraderServiceApi(trader).place_expressive_order(**_wire(pid, proposal))
        assert result.is_success() == opens, result.error
        assert _sent(trader) == ([(100, 'BUY', 7.0, 'LMT')] if opens else [])
        if not opens:
            assert 'older than proposal_ttl_hours' in str(result.error)
    finally:
        _close(trader)
