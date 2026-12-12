"""Invariant of record: an approved proposal authorises its own order, and no other.

With ``require_proposal_approval`` on, a reviewed and APPROVED proposal is the
ONLY thing that lets an opening share reach the broker. Whether a request is
that proposal's order is decided by ``trader.trading.proposal_authorization``;
the RPC handler (``TraderServiceApi.place_expressive_order``) asks it and
forwards ``allow_open`` to the placement path.

WHY THIS FILE EXISTS (the gap it closes)
    The rule was eleven conditions written inline in the RPC handler. Tests
    pinned the quantity, the amount budget, the age and "no proposal id".
    Every other condition - that the row is APPROVED at all, the side, the
    instrument, the execution spec, the owner, the idempotency key - could be
    replaced by ``True`` with the suite green, and so could all of them at
    once: ``bool(proposal)``. One approval was, as far as any test knew, a
    licence for any order.

THE PROPERTIES - each names what must never happen
    1. ONLY ITS OWN ORDER. For ALL approved proposals and ALL requests that
       differ from the approved order in any one or more respects - another
       instrument, the other side, another execution, another owner, another
       idempotency key, a currency or venue other than the one the proposal
       names, another size - opening is not authorised. The owner and the
       key are text a peer chooses, and ALMOST the approved text is not the
       approved text: another case, a space before or after, a cut, a longer
       one. An owner matched that loosely puts the order under another
       owner's name; a key matched that loosely is a second key, and a
       second key is a second order.
       The prices of the order and its size are numbers a peer chooses, and
       ALMOST the approved number is not the approved number either: a limit
       one cent above it is paid, a stop one percent below it is a larger
       loss, one ulp is the nearest other number there is - and nobody
       reviewed any of them.
    2. ONLY AN APPROVED ONE. A proposal in any other status authorises
       nothing, and neither does a proposal that does not exist.
    3. THE APPROVED SIZE, NEVER MORE. A quantity proposal authorises exactly
       its quantity. An amount proposal authorises a quantity only if the
       SERVER could value it and that value is within the budget (plus the
       documented one percent for the price moving between two snapshots). A
       proposal with neither authorises nothing.
    4. NO STALE APPROVAL. Past its time to live a proposal may not open, and
       one that cannot be dated never does.
    5. THE APPROVED ORDER ITSELF IS AUTHORISED. Refusing it is not the safe
       direction for free: the SDK files a refused approval as FAILED, which
       is terminal, and the trade the operator approved never happens.
    6. A REQUEST THAT CANNOT BE READ IS A REFUSAL - not an error, and never an
       authorisation. Wherever the unreadable thing sits among what the
       proposal asks of a request - an argument, a field of the contract
       that identifies the instrument or that the proposal names (its
       currency, its venue), an entry of the execution spec - and however
       reading it fails: the wire delivers ``Decimal('sNaN')``, which raises
       an ArithmeticError when it is compared with a number, and it delivers
       objects that have some of a contract's fields and lack others.
       It is never an ERROR, wherever it sits. NOT claimed here: that a
       request is refused for something unreadable, or missing, in a field
       of the contract the proposal does not name - the currency when it
       names none, the venue fields when it names no venue. Such a request
       is not the approved order either, and nothing in this file stands in
       the way of refusing it. An earlier form of this property demanded
       that it BE authorised, which forbade repairing the defect that
       follows from that answer: the placement path cannot place the
       request, and the approval is spent on it ('WP-04 finding 3': strict
       xfails on the real stack in ``tests/test_proposal_match_wiring.py``,
       where today's answer is pinned as today's).
    7. THE DECISION IS EXACTLY ITS SPECIFICATION. Over its whole (finite)
       domain: authorised if and only if every field agrees, the size is
       approved and the proposal has not expired.

    Deliberately NOT stated here: that the symbol TEXT must match. Today it
    must (BUG-56: a proposal typed ``audit`` or ``EURUSD`` is refused for its
    own instrument), but a different spelling of the same conId harms nobody,
    so the spec names the instrument by what identifies it. The text rule is
    pinned, as it stands, in ``tests/test_proposal_match_wiring.py``.

The objects are the real ones: ``TradeProposal`` / ``ExecutionSpec`` as the
store returns them and ``ib_async.Contract`` as the wire delivers it.
"""

import datetime as dt
import itertools
import math

from decimal import Decimal, InvalidOperation
from typing import Any, Dict, Optional, Tuple

from hypothesis import assume, given, settings, strategies as st
from ib_async import Contract
from trader.data.proposal_expiry import is_expired
from trader.objects import TradeLogSimple
from trader.trading import proposal_authorization as authorization
from trader.trading.proposal import ExecutionSpec, TradeProposal


_SETTINGS = settings(max_examples=300, deadline=None)

# The proposal-store statuses, written out (see test_proposal_machine.py).
_STATUSES = ['PENDING', 'APPROVED', 'REJECTED', 'EXECUTED', 'EXPIRED', 'FAILED']
_NAMES = st.text(alphabet='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._:- ',
                 min_size=1, max_size=10)
_SEC_TYPES = st.sampled_from(['STK', 'OPT', 'FUT', 'CASH', 'CFD', 'FOP', 'BOND'])
_CONIDS = st.integers(min_value=1, max_value=2 ** 31 - 1)
_SIDES = st.sampled_from(['BUY', 'SELL'])
_CURRENCIES = st.sampled_from(['USD', 'AUD', 'CAD', 'JPY', 'EUR', 'HKD'])
_VENUES = st.sampled_from(['SMART', 'NASDAQ', 'NYSE', 'ARCA', 'ASX', 'TSEJ', 'SEHK', 'IDEALPRO'])
# Sizes a real order can take, far beyond what any example reaches, fractional included.
_QUANTITIES = st.floats(min_value=1e-6, max_value=1e9, allow_nan=False, allow_infinity=False)
_PRICES = st.floats(min_value=0.01, max_value=1e6, allow_nan=False, allow_infinity=False)


@st.composite
def _specs(draw) -> ExecutionSpec:
    order_type = draw(st.sampled_from(['MARKET', 'LIMIT']))
    exit_type = draw(st.sampled_from(['NONE', 'NONE', 'STOP_LOSS', 'BRACKET']))
    return ExecutionSpec(
        order_type=order_type,
        limit_price=draw(_PRICES) if order_type == 'LIMIT' else None,
        exit_type=exit_type,
        take_profit_price=draw(_PRICES) if exit_type == 'BRACKET' else None,
        stop_loss_price=draw(_PRICES) if exit_type != 'NONE' else None,
        tif=draw(st.sampled_from(['DAY', 'GTC'])),
        outside_rth=draw(st.booleans()),
        allow_overnight=draw(st.booleans()))


class Approved:
    """An APPROVED proposal as the store returns it, and exactly its own order."""

    def __init__(self, row: TradeProposal, proposal_id: int, request: Dict[str, Any]):
        self.row = row
        self.proposal_id = proposal_id
        self.request = request

    def with_request(self, **changes) -> Dict[str, Any]:
        return {**self.request, **changes}

    def with_contract(self, **fields) -> Dict[str, Any]:
        current = self.request['contract']
        values = dict(symbol=current.symbol, secType=current.secType, conId=current.conId,
                      currency=current.currency, exchange=current.exchange,
                      primaryExchange=current.primaryExchange)
        values.update(fields)
        return {**self.request, 'contract': Contract(**values)}


@st.composite
def _approved(draw, sized_by: Optional[str] = None, names: Tuple[str, ...] = ()) -> Approved:
    """``names``: hints the proposal must carry ('currency', 'venue'); otherwise it may or may not."""
    proposal_id = draw(st.integers(min_value=1, max_value=10 ** 6))
    symbol, sec_type, con_id, side = draw(_NAMES), draw(_SEC_TYPES), draw(_CONIDS), draw(_SIDES)
    spec = draw(_specs())
    metadata: Dict[str, Any] = {draw(st.sampled_from(['con_id', 'conId'])): con_id}
    owner = draw(st.one_of(st.none(), _NAMES))              # None: a manual proposal
    if owner is not None:
        metadata['strategy'] = owner
    key = draw(st.one_of(st.none(), _NAMES))                # None: keyed by its id
    if key is not None:
        metadata['client_intent_id'] = key
    named_currency = draw(_CURRENCIES if 'currency' in names else st.one_of(st.just(''), _CURRENCIES))
    named_venue = draw(_VENUES if 'venue' in names else st.one_of(st.just(''), _VENUES))
    sized_by = sized_by or draw(st.sampled_from(['quantity', 'quantity', 'amount']))
    quantity = draw(_QUANTITIES)
    row = TradeProposal(
        symbol=symbol, action=side,
        quantity=quantity if sized_by == 'quantity' else None,
        amount=draw(st.floats(min_value=1.0, max_value=1e9)) if sized_by == 'amount' else None,
        execution=spec, metadata=metadata, status='APPROVED', sec_type=sec_type,
        currency=named_currency, exchange=named_venue, id=proposal_id,
        created_at=dt.datetime(2026, 12, 8, 14, 0))
    # The contract the approval resolves to. Where the proposal names a venue
    # it is the route or the listing exchange - either satisfies the hint.
    route, listing = draw(_VENUES), draw(_VENUES)
    if named_venue:
        if draw(st.booleans()):
            route = named_venue
        else:
            listing = named_venue
    contract = Contract(symbol=symbol, secType=sec_type, conId=con_id,
                        currency=named_currency or draw(_CURRENCIES),
                        exchange=route, primaryExchange=listing)
    request = dict(contract=contract, action=side, quantity=quantity,
                   execution_spec=spec.to_dict(),
                   algo_name=owner if owner is not None else 'proposal',
                   client_intent_id=key if key is not None else f'proposal:{proposal_id}')
    return Approved(row, proposal_id, request)


def _within_budget(row: TradeProposal) -> Optional[authorization.BaseValue]:
    """The server's valuation of an amount-sized order that fits its budget."""
    return authorization.BaseValue(row.amount, True) if row.quantity is None else None


def _authorised(row, proposal_id, request, base_value=None, expired=False) -> bool:
    """The decision as the handler composes it: compare, size, decide."""
    compared = authorization.compare(row, proposal_id, **request)
    sized = authorization.sized_as_approved(compared, base_value)
    return bool(authorization.proposal_authorizes(compared.agreement, sized, expired))


def _spellings_near(text: str) -> list:
    """What a forgiving comparison takes for ``text``, none of which IS ``text``.

    Another case; white space before or after (the kinds ``str.strip`` removes
    and one it does not); the text without its own surrounding white space; a
    cut at either end; a longer text that begins with it.
    """
    no_break_space, zero_width_space = chr(0xa0), chr(0x200b)
    variants = {
        text.upper(), text.lower(), text.swapcase(), text.title(), text.capitalize(), text.casefold(),
        ' ' + text, text + ' ', ' ' + text + ' ', '\t' + text, text + '\t', text + '\n', text + '\r\n',
        text + no_break_space, no_break_space + text, text + zero_width_space,
        text.strip(), text.lstrip(), text.rstrip(),
        text[:-1], text[1:], text + text[-1:], text + text, text + ':2', text + '.',
    }
    variants.discard(text)
    return sorted(variants)


def _near_misses(text: str):
    return st.sampled_from(_spellings_near(text))


# ----------------------------------------------------------------------------- 5 (the control for all)

class TestTheApprovedOrderItselfIsAuthorised:
    @_SETTINGS
    @given(approved=_approved())
    def test_exactly_the_approved_order_is_authorised(self, approved):
        assert _authorised(approved.row, approved.proposal_id, approved.request,
                           _within_budget(approved.row))

    def test_pinned_a_manual_quantity_proposal(self):
        """The plainest approval there is: 7 shares, no strategy, no hints, keyed by its id."""
        row = TradeProposal('AMD', 'BUY', quantity=7.0, metadata={'con_id': 4391}, status='APPROVED', id=17)
        request = dict(contract=Contract(symbol='AMD', secType='STK', conId=4391, exchange='SMART',
                                         primaryExchange='NASDAQ', currency='USD'),
                       action='BUY', quantity=7.0, execution_spec=ExecutionSpec().to_dict(),
                       algo_name='proposal', client_intent_id='proposal:17')
        assert _authorised(row, 17, request)


# ----------------------------------------------------------------------------- 1

class TestOnlyItsOwnOrder:
    """Every respect in which a request can be a DIFFERENT order from the approved one."""

    @_SETTINGS
    @given(approved=_approved(), other=_CONIDS)
    def test_another_instrument_is_never_authorised(self, approved, other):
        assume(other != approved.request['contract'].conId)
        request = approved.with_contract(conId=other)
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved(), other=_SEC_TYPES)
    def test_another_kind_of_instrument_is_never_authorised(self, approved, other):
        """An option is not the stock it is written on, whatever conId the request claims."""
        assume(other != approved.row.sec_type)
        request = approved.with_contract(secType=other)
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved())
    def test_the_other_side_is_never_authorised(self, approved):
        other = 'SELL' if approved.row.action == 'BUY' else 'BUY'
        request = approved.with_request(action=other)
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved(), other=_specs())
    def test_another_execution_is_never_authorised(self, approved, other):
        """Another order type, price, exit leg, time in force or session flag."""
        assume(other.to_dict() != approved.request['execution_spec'])
        request = approved.with_request(execution_spec=other.to_dict())
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved(), data=st.data())
    def test_an_execution_with_an_entry_missing_or_added_is_never_authorised(self, approved, data):
        spec = dict(approved.request['execution_spec'])
        if data.draw(st.booleans()):
            spec.pop(data.draw(st.sampled_from(sorted(spec))))
        else:
            spec[data.draw(st.sampled_from(['trailing_stop_percent', 'good_till_date', 'extra']))] = 1.0
        request = approved.with_request(execution_spec=spec)
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved(), other=_NAMES)
    def test_another_owner_is_never_authorised(self, approved, other):
        """The owner decides whose fills these are and whose working exits the order may displace."""
        assume(other != approved.request['algo_name'])
        request = approved.with_request(algo_name=other)
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved(), other=st.one_of(_NAMES, st.just('')))
    def test_another_idempotency_key_is_never_authorised(self, approved, other):
        """One approval is spent under one key: a second key would be a second order."""
        assume(other != approved.request['client_intent_id'])
        request = approved.with_request(client_intent_id=other)
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved(names=('currency',)), other=_CURRENCIES)
    def test_a_currency_other_than_the_one_named_is_never_authorised(self, approved, other):
        assume(other != approved.row.currency)
        request = approved.with_contract(currency=other)
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved(names=('venue',)), route=_VENUES, listing=_VENUES)
    def test_a_venue_other_than_the_one_named_is_never_authorised(self, approved, route, listing):
        assume(approved.row.exchange not in (route, listing))
        request = approved.with_contract(exchange=route, primaryExchange=listing)
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved(), data=st.data())
    def test_a_near_miss_of_the_owner_is_never_authorised(self, approved, data):
        """Almost the approved owner is another owner.

        The order would carry that name: its fills, the working exits it may
        displace and the turnover it is counted against would be someone
        else's - or nobody's.
        """
        near = data.draw(_near_misses(approved.request['algo_name']))
        request = approved.with_request(algo_name=near)
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved(), data=st.data())
    def test_a_near_miss_of_the_idempotency_key_is_never_authorised(self, approved, data):
        """Almost the approved key is another key - and the intent journal, which keys by the
        exact text, would take it for a fresh one: one approval, two orders."""
        near = data.draw(_near_misses(approved.request['client_intent_id']))
        request = approved.with_request(client_intent_id=near)
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    def test_pinned_the_owner_and_the_key_in_another_case_and_with_a_space(self):
        """The four wrong comparisons that passed every test: owner or key compared without
        regard to case, or with surrounding white space stripped from both sides."""
        row = TradeProposal('AMD', 'BUY', quantity=7.0, status='APPROVED', id=17,
                            metadata={'con_id': 4391, 'strategy': 'orb_amd'})
        exact = dict(contract=Contract(symbol='AMD', secType='STK', conId=4391, exchange='SMART',
                                       primaryExchange='NASDAQ', currency='USD'),
                     action='BUY', quantity=7.0, execution_spec=ExecutionSpec().to_dict(),
                     algo_name='orb_amd', client_intent_id='proposal:17')
        assert _authorised(row, 17, exact)
        for owner in ('ORB_AMD', 'Orb_Amd', 'orb_amd ', ' orb_amd', 'orb_amd\n', 'orb_am', 'orb_amd2'):
            assert not _authorised(row, 17, {**exact, 'algo_name': owner}), owner
        for key in ('PROPOSAL:17', 'Proposal:17', 'proposal:17 ', ' proposal:17', 'proposal:17\n',
                    'proposal:1', 'proposal:170', 'proposal:17:2'):
            assert not _authorised(row, 17, {**exact, 'client_intent_id': key}), key

    def test_the_near_misses_are_near_and_are_misses(self):
        """Guard the guard: the family holds another case, padding a strip() removes, the stripped
        text, a cut and a longer one - and never the text itself."""
        for text in ('orb_amd', 'proposal', 'proposal:17', ' Padded Name ', 'A', 'z9'):
            near = _spellings_near(text)
            assert text not in near
            assert {text.upper(), text.lower(), text + ' ', ' ' + text, text[:-1], text + ':2'} - {text} <= set(near)
            assert any(variant.strip() == text.strip() for variant in near)
            assert any(variant.lower() == text.lower() for variant in near)
        assert 'Padded Name' in _spellings_near(' Padded Name ')

    @_SETTINGS
    @given(approved=_approved(names=('currency',)), blank=st.sampled_from(['', None, 0]))
    def test_a_contract_that_states_no_currency_is_not_in_the_currency_named(self, approved, blank):
        """Saying nothing is not agreeing: the hint is the proposal's, and only a contract in that
        currency satisfies it."""
        request = approved.with_contract(currency=blank)
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved(names=('venue',)), route=st.sampled_from(['', None]),
           listing=st.sampled_from(['', None]))
    def test_a_contract_that_names_no_venue_is_not_at_the_venue_named(self, approved, route, listing):
        request = approved.with_contract(exchange=route, primaryExchange=listing)
        assert not _authorised(approved.row, approved.proposal_id, request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved(), data=st.data())
    def test_any_combination_of_differences_is_never_authorised(self, approved, data):
        """Differences do not cancel: two wrong fields are not a right order."""
        changes = data.draw(st.sets(st.sampled_from(
            ['instrument', 'kind', 'side', 'execution', 'owner', 'key', 'size']), min_size=1))
        request = dict(approved.request)
        contract_fields: Dict[str, Any] = {}
        if 'instrument' in changes:
            contract_fields['conId'] = approved.request['contract'].conId + 1
        if 'kind' in changes:
            contract_fields['secType'] = 'CFD' if approved.row.sec_type != 'CFD' else 'STK'
        if contract_fields:
            request = approved.with_contract(**contract_fields)
        if 'side' in changes:
            request['action'] = 'SELL' if approved.row.action == 'BUY' else 'BUY'
        if 'execution' in changes:
            request['execution_spec'] = {**request['execution_spec'], 'tif': 'IOC'}
        if 'owner' in changes:
            request['algo_name'] = request['algo_name'] + '!'
        if 'key' in changes:
            request['client_intent_id'] = request['client_intent_id'] + '!'
        if 'size' in changes:
            request['quantity'] = request['quantity'] * 2
        base_value = None if 'size' in changes else _within_budget(approved.row)
        assert not _authorised(approved.row, approved.proposal_id, request, base_value)

    def test_pinned_a_row_alone_authorises_nothing(self):
        """The collapse that passed 968 tests: ``matches = bool(proposal)``.

        An APPROVED row for 7 AMD exists; the request is to SELL 5,000 of
        another instrument under another owner and key.
        """
        row = TradeProposal('AMD', 'BUY', quantity=7.0, metadata={'con_id': 4391}, status='APPROVED')
        request = dict(contract=Contract(symbol='NVDA', secType='STK', conId=4815747, exchange='SMART',
                                         currency='USD'),
                       action='SELL', quantity=5000.0,
                       execution_spec=ExecutionSpec(order_type='LIMIT', limit_price=0.01).to_dict(),
                       algo_name='orb_nvda', client_intent_id='anything')
        assert not _authorised(row, 17, request)


# ----------------------------------------------------------------------------- 1, for its numbers

# The numbers an execution spec carries, written out: ExecutionSpec's Optional[float] fields.
_NUMERIC_ENTRIES = ('limit_price', 'take_profit_price', 'stop_loss_price', 'trailing_stop_percent',
                    'trailing_stop_amount')


@st.composite
def _priced_specs(draw) -> ExecutionSpec:
    """A limit order with any kind of exit: every number a spec can carry turns up."""
    exit_type = draw(st.sampled_from(['NONE', 'STOP_LOSS', 'BRACKET', 'TRAILING_STOP', 'TRAILING_STOP']))
    by_percent = draw(st.booleans())
    return ExecutionSpec(
        order_type='LIMIT', limit_price=draw(_PRICES), exit_type=exit_type,
        take_profit_price=draw(_PRICES) if exit_type == 'BRACKET' else None,
        stop_loss_price=draw(_PRICES) if exit_type in ('STOP_LOSS', 'BRACKET') else None,
        trailing_stop_percent=(draw(st.floats(min_value=0.01, max_value=50.0))
                               if exit_type == 'TRAILING_STOP' and by_percent else None),
        trailing_stop_amount=draw(_PRICES) if exit_type == 'TRAILING_STOP' and not by_percent else None,
        tif=draw(st.sampled_from(['DAY', 'GTC'])),
        outside_rth=draw(st.booleans()),
        allow_overnight=draw(st.booleans()))


@st.composite
def _approved_at_prices(draw) -> Approved:
    """An APPROVED proposal whose order carries prices, and exactly that order."""
    approved = draw(_approved())
    spec = draw(_priced_specs())
    approved.row.execution = spec
    approved.request = {**approved.request, 'execution_spec': spec.to_dict()}
    return approved


def _moved(number: float) -> Dict[str, float]:
    """``number`` moved a little and moved a lot, each way. None of the results IS ``number``.

    One ulp is the nearest other number; one cent the nearest other price a
    venue quotes; one percent is "the same" to a tolerance; half and half as
    much again are another order by any reading.
    """
    return {
        'one ulp up': math.nextafter(number, math.inf),
        'one ulp down': math.nextafter(number, -math.inf),
        'one cent up': number + 0.01,
        'one cent down': number - 0.01,
        'one percent up': number * 1.01,
        'one percent down': number * 0.99,
        'half as much again': number * 1.5,
        'half': number * 0.5,
    }


class TestAlmostTheApprovedNumberIsAnotherOrder:
    """Property 1 for the numbers of an order: every price of its execution spec, and its size."""

    @_SETTINGS
    @given(approved=_approved_at_prices())
    def test_the_approved_order_at_its_own_prices_is_authorised(self, approved):
        """The control for the refusals below: these proposals do authorise their own order."""
        assert _authorised(approved.row, approved.proposal_id, approved.request, _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved_at_prices())
    def test_a_price_moved_a_little_or_a_lot_is_never_authorised(self, approved):
        """For ALL approved orders, EVERY number of their execution spec and every move of it.

        A limit a cent higher is paid; a stop a percent lower is a larger
        loss; a target, or the distance a stop trails at, moved by one ulp is
        still not what was reviewed. A comparison of prices that forgives
        "about the same" places an order at a price nobody approved.
        """
        spec = approved.request['execution_spec']
        numbers = [entry for entry in _NUMERIC_ENTRIES if entry in spec]
        assert numbers, 'an order without a price: this property would say nothing'
        for entry in numbers:
            for how, moved in _moved(spec[entry]).items():
                assert moved != spec[entry], (entry, how)
                request = approved.with_request(execution_spec={**spec, entry: moved})
                assert not _authorised(approved.row, approved.proposal_id, request,
                                       _within_budget(approved.row)), (entry, how, spec[entry], moved)

    @_SETTINGS
    @given(approved=_approved(sized_by='quantity'))
    def test_a_quantity_moved_a_little_or_a_lot_is_never_authorised(self, approved):
        """One share more is more than was approved - and so is one ulp more."""
        quantity = approved.row.quantity
        for how, moved in {**_moved(quantity), 'one share up': quantity + 1.0,
                           'one share down': quantity - 1.0}.items():
            assert moved != quantity, how
            request = approved.with_request(quantity=moved)
            assert not _authorised(approved.row, approved.proposal_id, request), (how, quantity, moved)

    def test_pinned_a_limit_near_the_approved_one(self):
        """The counterexample of record: an approved LIMIT 10.50, and prices compared within five
        percent. Every test passed, and through the real stack the order was placed at 11.00, at
        10.51 and at 10.499999."""
        row = TradeProposal('AMD', 'BUY', quantity=7.0, metadata={'con_id': 4391}, status='APPROVED', id=17,
                            execution=ExecutionSpec(order_type='LIMIT', limit_price=10.5, tif='GTC'))
        exact = dict(contract=Contract(symbol='AMD', secType='STK', conId=4391, exchange='SMART',
                                       primaryExchange='NASDAQ', currency='USD'),
                     action='BUY', quantity=7.0, execution_spec=row.execution.to_dict(),
                     algo_name='proposal', client_intent_id='proposal:17')
        assert _authorised(row, 17, exact)
        for limit in (11.0, 10.51, 10.499999, 10.500001, 10.49, math.nextafter(10.5, math.inf),
                      math.nextafter(10.5, 0.0), 10.0, 5.25, 15.75):
            near = {**exact, 'execution_spec': {**exact['execution_spec'], 'limit_price': limit}}
            assert not _authorised(row, 17, near), limit

    def test_pinned_the_stop_and_the_target_of_a_bracket_near_the_approved_ones(self):
        row = TradeProposal('AMD', 'BUY', quantity=7.0, metadata={'con_id': 4391}, status='APPROVED', id=17,
                            execution=ExecutionSpec(order_type='LIMIT', limit_price=10.5, exit_type='BRACKET',
                                                    take_profit_price=12.0, stop_loss_price=9.0))
        exact = dict(contract=Contract(symbol='AMD', secType='STK', conId=4391, exchange='SMART',
                                       primaryExchange='NASDAQ', currency='USD'),
                     action='BUY', quantity=7.0, execution_spec=row.execution.to_dict(),
                     algo_name='proposal', client_intent_id='proposal:17')
        assert _authorised(row, 17, exact)
        for entry, value in (('stop_loss_price', 8.99), ('stop_loss_price', 8.91), ('stop_loss_price', 4.5),
                             ('take_profit_price', 12.01), ('take_profit_price', 11.88),
                             ('take_profit_price', math.nextafter(12.0, math.inf))):
            near = {**exact, 'execution_spec': {**exact['execution_spec'], entry: value}}
            assert not _authorised(row, 17, near), (entry, value)

    def test_the_numbers_are_every_number_an_execution_spec_holds(self):
        """Walked: a price added to ExecutionSpec must be moved here like the others."""
        import dataclasses
        numbers = {field.name for field in dataclasses.fields(ExecutionSpec) if field.type == Optional[float]}
        assert numbers == set(_NUMERIC_ENTRIES)

    def test_a_moved_number_is_another_number(self):
        """Guard the guard: eight moves, four each way, none of them the number itself."""
        for number in (0.01, 0.75, 2.0, 9.0, 10.5, 12.0, 1e6):
            moved = _moved(number)
            assert len(set(moved.values())) == 8 and number not in moved.values()
            assert sum(value > number for value in moved.values()) == 4
            assert math.nextafter(number, math.inf) == moved['one ulp up'] > number > moved['one ulp down']


# ----------------------------------------------------------------------------- 2

class TestOnlyAnApprovedProposal:
    @_SETTINGS
    @given(approved=_approved(), status=st.one_of(
        st.sampled_from([s for s in _STATUSES if s != 'APPROVED']),
        st.sampled_from(['approved', 'Approved', ' APPROVED', 'APPROVED ', '', 'APPROVE', 'APPROVED\n']),
        _NAMES))
    def test_a_proposal_in_any_other_status_authorises_nothing(self, approved, status):
        """PENDING is not yet reviewed; EXECUTED is spent; REJECTED, EXPIRED and FAILED are dead."""
        assume(status != 'APPROVED')
        approved.row.status = status
        assert not _authorised(approved.row, approved.proposal_id, approved.request,
                               _within_budget(approved.row))

    @_SETTINGS
    @given(approved=_approved())
    def test_a_proposal_that_does_not_exist_authorises_nothing(self, approved):
        assert not _authorised(None, approved.proposal_id, approved.request,
                               authorization.BaseValue(0.0, True))

    def test_the_statuses_are_the_documented_six(self):
        """If the state machine grows a status, decide here whether it may authorise."""
        from trader.trading.proposal import ProposalStatus
        assert {status.value for status in ProposalStatus} == set(_STATUSES)


# ----------------------------------------------------------------------------- 3

_ANY_FLOAT = st.one_of(
    st.floats(allow_nan=True, allow_infinity=True),
    st.sampled_from([0.0, -0.0, 1e-300, 5e-324, 1.7976931348623157e308, float('nan'),
                     float('inf'), float('-inf')]))


class TestTheApprovedSizeNeverMore:
    @_SETTINGS
    @given(approved=_approved(sized_by='quantity'), submitted=_QUANTITIES)
    def test_a_quantity_proposal_authorises_exactly_its_quantity(self, approved, submitted):
        request = approved.with_request(quantity=submitted)
        assert _authorised(approved.row, approved.proposal_id, request) is (submitted == approved.row.quantity)

    @_SETTINGS
    @given(approved=_approved(sized_by='quantity'),
           submitted=st.sampled_from([float('nan'), float('inf'), float('-inf'), 0.0, -0.0, -1.0, -1e9]))
    def test_a_quantity_that_is_not_a_positive_number_is_never_authorised(self, approved, submitted):
        """Not even when the proposal's own quantity is the same nonsense."""
        approved.row.quantity = submitted
        request = approved.with_request(quantity=submitted)
        assert not _authorised(approved.row, approved.proposal_id, request)

    @_SETTINGS
    @given(approved=_approved(sized_by='amount'), value=_ANY_FLOAT, evaluable=st.booleans())
    def test_an_amount_proposal_never_authorises_more_than_its_budget_buys(self, approved, value, evaluable):
        """Whatever the server's valuation is - NaN, infinite, unreadable - authorised implies within budget."""
        base_value = authorization.BaseValue(value, evaluable)
        if _authorised(approved.row, approved.proposal_id, approved.request, base_value):
            assert evaluable, 'authorised on a valuation the server could not make'
            assert value <= approved.row.amount * 1.01
            assert math.isfinite(approved.row.amount)

    @_SETTINGS
    @given(approved=_approved(sized_by='amount'), fraction=st.floats(min_value=0.0, max_value=1.0))
    def test_an_amount_proposal_authorises_what_its_budget_buys(self, approved, fraction):
        base_value = authorization.BaseValue(approved.row.amount * fraction, True)
        assert _authorised(approved.row, approved.proposal_id, approved.request, base_value)

    @_SETTINGS
    @given(approved=_approved(sized_by='amount'), excess=st.floats(min_value=1.011, max_value=1e6))
    def test_a_quantity_worth_more_than_the_budget_is_never_authorised(self, approved, excess):
        """More than one percent over: not the price moving between two snapshots."""
        base_value = authorization.BaseValue(approved.row.amount * excess, True)
        assert not _authorised(approved.row, approved.proposal_id, approved.request, base_value)

    @_SETTINGS
    @given(approved=_approved(sized_by='amount'), value=_ANY_FLOAT)
    def test_an_order_the_server_could_not_value_is_never_authorised(self, approved, value):
        """No price, no FX rate, no multiplier: unknown is not within budget."""
        assert not _authorised(approved.row, approved.proposal_id, approved.request,
                               authorization.BaseValue(value, False))
        assert not _authorised(approved.row, approved.proposal_id, approved.request, None)

    @_SETTINGS
    @given(approved=_approved(sized_by='amount'), budget=st.sampled_from([float('nan'), float('inf'), float('-inf')]),
           value=_ANY_FLOAT)
    def test_a_budget_that_is_not_a_number_authorises_nothing(self, approved, budget, value):
        approved.row.amount = budget
        assert not _authorised(approved.row, approved.proposal_id, approved.request,
                               authorization.BaseValue(value, True))

    @_SETTINGS
    @given(approved=_approved(), submitted=_QUANTITIES, value=_ANY_FLOAT, evaluable=st.booleans())
    def test_a_proposal_with_neither_quantity_nor_amount_authorises_nothing(
            self, approved, submitted, value, evaluable):
        approved.row.quantity = None
        approved.row.amount = None
        request = approved.with_request(quantity=submitted)
        assert not _authorised(approved.row, approved.proposal_id, request,
                               authorization.BaseValue(value, evaluable))

    @_SETTINGS
    @given(approved=_approved(sized_by='quantity'), value=_ANY_FLOAT, submitted=_QUANTITIES)
    def test_a_quantity_proposal_is_never_judged_by_a_valuation(self, approved, value, submitted):
        """A cheap valuation does not make another quantity the approved one."""
        assume(submitted != approved.row.quantity)
        request = approved.with_request(quantity=submitted)
        assert not _authorised(approved.row, approved.proposal_id, request,
                               authorization.BaseValue(value, True))

    def test_pinned_the_budget_boundary(self):
        """Exactly budget x 1.01 is within; the next float above is not."""
        limit = 2000.0 * (1.0 + 0.01)
        assert authorization.size_approved(None, 2000.0, 20.0, authorization.BaseValue(limit, True))
        assert not authorization.size_approved(
            None, 2000.0, 20.0, authorization.BaseValue(math.nextafter(limit, math.inf), True))
        assert authorization.BUDGET_MATCH_TOLERANCE == 0.01


# ----------------------------------------------------------------------------- 4

_INSTANTS = st.datetimes(min_value=dt.datetime(2020, 1, 1), max_value=dt.datetime(2035, 1, 1))
_SPANS = st.timedeltas(min_value=dt.timedelta(microseconds=1), max_value=dt.timedelta(days=400))


class TestNoStaleApproval:
    @_SETTINGS
    @given(approved=_approved(), created=_INSTANTS, age=st.timedeltas(
        min_value=dt.timedelta(0), max_value=dt.timedelta(days=800)), ttl=_SPANS)
    def test_a_proposal_opens_only_within_its_time_to_live(self, approved, created, age, ttl):
        """For ALL ages and ALL time-to-live settings: authorised iff age <= ttl."""
        expired = is_expired(created, created + age, ttl)
        assert _authorised(approved.row, approved.proposal_id, approved.request,
                           _within_budget(approved.row), expired=expired) is (age <= ttl)

    @_SETTINGS
    @given(approved=_approved(), now=_INSTANTS, ttl=_SPANS)
    def test_a_proposal_that_cannot_be_dated_never_opens(self, approved, now, ttl):
        assert not _authorised(approved.row, approved.proposal_id, approved.request,
                               _within_budget(approved.row), expired=is_expired(None, now, ttl))

    @_SETTINGS
    @given(approved=_approved(), created=_INSTANTS, age=st.timedeltas(
        min_value=dt.timedelta(0), max_value=dt.timedelta(days=800)))
    def test_with_the_age_rule_switched_off_age_alone_never_refuses(self, approved, created, age):
        """``proposal_ttl_hours: 0`` - the operator's choice, and only theirs."""
        assert _authorised(approved.row, approved.proposal_id, approved.request,
                           _within_budget(approved.row), expired=is_expired(created, created + age, None))

    @_SETTINGS
    @given(approved=_approved())
    def test_an_expired_proposal_authorises_nothing_however_exact_the_order(self, approved):
        assert not _authorised(approved.row, approved.proposal_id, approved.request,
                               _within_budget(approved.row), expired=True)


# ----------------------------------------------------------------------------- 6

# What a raw RPC peer can put where an argument should be.
_NONSENSE = st.one_of(
    st.none(), st.text(max_size=6), st.binary(max_size=6), st.lists(st.integers(), max_size=3),
    st.dictionaries(st.text(max_size=3), st.integers(), max_size=2),
    st.sampled_from([(), {1, 2}, object, float('nan'), float('inf'), float('-inf'), 10 ** 400]))
_NUMBERS = st.one_of(st.booleans(), st.integers(), st.floats(allow_nan=False, allow_infinity=False),
                     st.sampled_from([Decimal('7'), Decimal('0')]))
_ARGUMENTS = ['contract', 'action', 'quantity', 'execution_spec', 'algo_name', 'client_intent_id']
_IDENTIFYING = ('symbol', 'secType', 'conId', 'currency', 'exchange', 'primaryExchange')


class _Unreadable:
    """A value that answers nothing: compared, hashed, converted or asked whether it is true, it raises."""

    def __init__(self, error: type):
        self.error = error

    def _refuse(self, *args: Any, **kwargs: Any):
        raise self.error('this value cannot be read')

    __eq__ = __ne__ = __lt__ = __le__ = __gt__ = __ge__ = _refuse                          # type: ignore[assignment]
    __hash__ = __bool__ = __float__ = __int__ = __index__ = __len__ = __iter__ = _refuse   # type: ignore[assignment]

    def __repr__(self) -> str:
        return f'<unreadable: raises {self.error.__name__}>'


# The ways reading a value can fail. Not one kind: an earlier form of the match
# expected TypeError and ValueError and was undone by an ArithmeticError.
_ERRORS = [ArithmeticError, InvalidOperation, ZeroDivisionError, OverflowError, FloatingPointError,
           TypeError, ValueError, UnicodeError, LookupError, KeyError, IndexError, AttributeError,
           RuntimeError, RecursionError, NotImplementedError, AssertionError, OSError, EOFError,
           BufferError, StopIteration, Exception]
# The signalling NaN is the one the wire delivers; the others stand for whatever comes next.
_UNREADABLE = st.one_of(st.just(Decimal('sNaN')), st.builds(_Unreadable, st.sampled_from(_ERRORS)))
# Where in a request a value sits: a whole argument, a field of the contract, an entry of the spec.
# The symbol is left out on purpose: whether the symbol TEXT is compared at all is BUG-56, and this
# file says nothing about it either way (see the module docstring).
_PLACES = ([('argument', name) for name in _ARGUMENTS]
           + [('contract', name) for name in _IDENTIFYING if name != 'symbol']
           + [('spec', 'an entry')])


class TestARequestThatCannotBeReadIsARefusal:
    @_SETTINGS
    @given(approved=_approved(sized_by='quantity'), argument=st.sampled_from(_ARGUMENTS), data=st.data())
    def test_nonsense_in_any_argument_is_refused_not_raised(self, approved, argument, data):
        """The answer is no - never an exception the caller could take for an outage, never yes."""
        # a number where the quantity should be is a quantity; everywhere else it is nonsense too
        value = data.draw(_NONSENSE if argument == 'quantity' else st.one_of(_NONSENSE, _NUMBERS))
        assume(not isinstance(value, str) or value != approved.request[argument])
        request = approved.with_request(**{argument: value})
        assert not _authorised(approved.row, approved.proposal_id, request)

    @_SETTINGS
    @given(approved=_approved(sized_by='quantity'),
           missing=st.sets(st.sampled_from(['secType', 'conId', 'currency', 'exchange', 'primaryExchange']),
                           min_size=1))
    def test_a_contract_that_lacks_what_identifies_it_is_refused(self, approved, missing):
        """A missing attribute equals nothing - not even a field the proposal left empty.

        What the proposal asks for must be there: the security type and the
        conId always, the currency when it names one, and - when it names a
        venue - BOTH venue fields, the route and the listing exchange: an
        object that lacks either is not a contract, and the one it has does
        not speak for it.

        Nothing is said here about an object that lacks only what the
        proposal does NOT ask for. It is not a contract either; refusing it
        harms nobody, and today's answer for it (authorised) is pinned as
        today's in ``tests/test_proposal_match_wiring.py``.
        """
        contract = approved.request['contract']
        present = {name: getattr(contract, name) for name in _IDENTIFYING if name not in missing}
        partial = type('PartialContract', (), present)()
        row = approved.row
        asked_for = {'secType', 'conId'}
        if row.currency:
            asked_for.add('currency')
        if row.exchange:
            asked_for |= {'exchange', 'primaryExchange'}
        assume(missing & asked_for)
        assert not _authorised(row, approved.proposal_id, approved.with_request(contract=partial))

    def test_pinned_a_proposal_with_nothing_recorded_does_not_match_a_contract_with_nothing(self):
        """No conId recorded and no conId sent are not 'the same conId'."""
        row = TradeProposal('AMD', 'BUY', quantity=7.0, metadata={}, status='APPROVED')
        request = dict(contract=None, action='BUY', quantity=7.0,
                       execution_spec=ExecutionSpec().to_dict(), algo_name='proposal',
                       client_intent_id='proposal:17')
        assert not _authorised(row, 17, request)
        assert not authorization.compare(row, 17, **request).agreement.con_id

    # -- a VALUE that cannot be read, wherever it sits ----------------------------------

    @_SETTINGS
    @given(approved=_approved(sized_by='quantity'), where=st.sampled_from(_PLACES), unreadable=_UNREADABLE,
           data=st.data())
    def test_a_value_that_cannot_be_read_is_refused_not_raised(self, approved, where, unreadable, data):
        """For ALL approved orders, ALL places in the request and ALL ways reading can fail.

        The answer is an answer: never an exception, whatever kind the
        unreadable value raises and wherever it sits. And wherever the
        proposal asks something of that place - every argument, the fields
        that identify the instrument, every entry of the execution spec, the
        currency when it names one, both venue fields when it names a venue -
        the answer is no.

        Nothing is said here about a value that sits in a field the proposal
        does NOT ask for: the currency of a proposal that names none, a venue
        field of a proposal that names no venue. Such a request is not the
        approved order either - what it carries there is not a currency, not
        a venue - and refusing it harms nobody. Today's answer for it
        (authorised) is pinned as today's in
        ``tests/test_proposal_match_wiring.py``, beside what follows from it
        on the real stack: the placement path cannot place such a request,
        and the approval is spent on it ('WP-04 finding 3').
        """
        row = approved.row
        kind, name = where
        if kind == 'argument':
            request = approved.with_request(**{name: unreadable})
        elif kind == 'contract':
            request = approved.with_contract(**{name: unreadable})
        else:
            entry = data.draw(st.sampled_from(sorted(approved.request['execution_spec'])))
            request = approved.with_request(
                execution_spec={**approved.request['execution_spec'], entry: unreadable})
        asked_for = not (kind == 'contract' and (
            (name == 'currency' and not row.currency)
            or (name in ('exchange', 'primaryExchange') and not row.exchange)))
        answer = _authorised(row, approved.proposal_id, request)        # it answers: nothing is raised
        assert answer in (True, False)
        if asked_for:
            assert answer is False

    @_SETTINGS
    @given(approved=_approved(sized_by='quantity'), unreadable=_UNREADABLE, data=st.data())
    def test_an_unreadable_value_beside_another_difference_is_still_a_refusal(self, approved, unreadable, data):
        """An earlier difference does not turn the answer into an error, nor a later one into a yes."""
        other = 'SELL' if approved.row.action == 'BUY' else 'BUY'
        field = data.draw(st.sampled_from(['symbol', 'secType', 'conId', 'currency', 'exchange']))
        request = approved.with_contract(**{field: unreadable})
        assert not _authorised(approved.row, approved.proposal_id, {**request, 'action': other})
        request = approved.with_request(quantity=unreadable)
        assert not _authorised(approved.row, approved.proposal_id, {**request, 'algo_name': 'someone else'})

    def test_pinned_a_signalling_nan_where_a_number_belongs(self):
        """The counterexample of record. ``Decimal('sNaN')`` crosses the RPC wire, and comparing it
        with a number raises decimal.InvalidOperation: an ArithmeticError, neither the TypeError nor
        the ValueError a malformed value usually gives. An earlier form of the match let it out."""
        snan = Decimal('sNaN')
        try:
            100 == snan
        except InvalidOperation as raised:
            assert isinstance(raised, ArithmeticError) and not isinstance(raised, (TypeError, ValueError))
        else:
            raise AssertionError('comparing a number with a signalling NaN no longer raises: '
                                 'this pin has lost its counterexample')
        row = TradeProposal('AMD', 'BUY', quantity=7.0, metadata={'con_id': 4391}, status='APPROVED', id=17,
                            execution=ExecutionSpec(order_type='LIMIT', limit_price=10.5))
        exact = dict(contract=Contract(symbol='AMD', secType='STK', conId=4391, exchange='SMART',
                                       primaryExchange='NASDAQ', currency='USD'),
                     action='BUY', quantity=7.0, execution_spec=row.execution.to_dict(),
                     algo_name='proposal', client_intent_id='proposal:17')
        assert _authorised(row, 17, exact)
        as_the_conid = {**exact, 'contract': Contract(symbol='AMD', secType='STK', conId=snan, exchange='SMART',
                                                      primaryExchange='NASDAQ', currency='USD')}
        as_the_limit = {**exact, 'execution_spec': {**exact['execution_spec'], 'limit_price': snan}}
        as_a_flag = {**exact, 'execution_spec': {**exact['execution_spec'], 'outside_rth': snan}}
        as_the_quantity = {**exact, 'quantity': snan}
        for request in (as_the_conid, as_the_limit, as_a_flag, as_the_quantity):
            assert not _authorised(row, 17, request)
            # and beside an earlier difference - the other side, a row that is not APPROVED
            assert not _authorised(row, 17, {**request, 'action': 'SELL'})
            pending = TradeProposal('AMD', 'BUY', quantity=7.0, metadata={'con_id': 4391}, status='PENDING',
                                    id=17, execution=ExecutionSpec(order_type='LIMIT', limit_price=10.5))
            assert not _authorised(pending, 17, request)
        compared = authorization.compare(row, 17, **as_the_conid)
        assert [flag for flag, agrees in compared.agreement._asdict().items() if not agrees] == ['con_id']

    # -- an object that has some of a contract's fields ----------------------------------

    @_SETTINGS
    @given(approved=_approved(names=('venue',)), lacking=st.sampled_from(['exchange', 'primaryExchange']))
    def test_a_contract_that_lacks_a_venue_field_is_not_at_the_venue_named(self, approved, lacking):
        """Not even when the field it HAS names the venue.

        The hint is satisfied by the route or by the listing exchange of a
        CONTRACT. An object with only one of the two is something else that
        happens to carry a venue; the order it describes is not the one that
        was reviewed.
        """
        contract = approved.request['contract']
        present = {name: getattr(contract, name) for name in _IDENTIFYING if name != lacking}
        partial = type('PartialContract', (), present)()
        assert not _authorised(approved.row, approved.proposal_id, approved.with_request(contract=partial),
                               _within_budget(approved.row))

    def test_pinned_a_trade_log_row_where_the_contract_belongs(self):
        """The counterexample of record. ``trader.objects.TradeLogSimple`` crosses the RPC wire and
        has a symbol, a security type, a conId, a currency and an exchange - and no listing exchange.
        Sent as the contract of a proposal that names its exchange, an earlier form of the match
        authorised it; the placement path then failed and left the approval spent."""
        row = TradeProposal('AMD', 'BUY', quantity=7.0, metadata={'con_id': 4391}, status='APPROVED', id=17,
                            exchange='NASDAQ', currency='USD')
        fields = dict(conId=4391, secType='STK', symbol='AMD', exchange='NASDAQ', currency='USD')
        sent = TradeLogSimple(time=dt.datetime(2026, 12, 8, 15, 0), **fields)
        assert not hasattr(sent, 'primaryExchange')
        request = dict(contract=sent, action='BUY', quantity=7.0, execution_spec=ExecutionSpec().to_dict(),
                       algo_name='proposal', client_intent_id='proposal:17')
        assert not _authorised(row, 17, request)
        # the control: the same fields on a contract are the approved order
        assert _authorised(row, 17, {**request, 'contract': Contract(**fields)})


# ----------------------------------------------------------------------------- 7

_FLAGS = authorization.Agreement._fields


class TestTheDecisionIsExactlyItsSpecification:
    def test_the_whole_domain_of_the_decision(self):
        """Every input there is (8,192 of them): authorised iff every field agrees, the size is
        approved and the proposal has not expired."""
        seen = 0
        for values in itertools.product((False, True), repeat=len(_FLAGS) + 2):
            *flags, sized, expired = values
            agreement = authorization.Agreement(*flags)
            expected = all(flags) and sized and not expired
            assert bool(authorization.proposal_authorizes(agreement, sized, expired)) is expected, (
                agreement, sized, expired)
            seen += expected
        assert seen == 1, 'exactly one input authorises: everything agrees, sized, not expired'

    def test_what_must_be_compared_is_compared(self):
        """Written out, not imported: dropping one of these from the agreement fails here.

        The symbol TEXT is compared today as well; it is deliberately not on
        this list (see the module docstring).
        """
        assert {'approved', 'side', 'sec_type', 'con_id', 'execution', 'currency', 'exchange',
                'owner', 'intent', 'quantity_valid'} <= set(_FLAGS)

    @_SETTINGS
    @given(flags=st.tuples(*[st.booleans()] * len(_FLAGS)))
    def test_the_server_is_asked_for_a_price_only_when_the_size_depends_on_it(self, flags):
        """An amount proposal whose every other field agrees - and nothing else."""
        agreement = authorization.Agreement(*flags)
        for quantity, amount in ((7.0, None), (None, 2000.0), (7.0, 2000.0), (None, None)):
            compared = authorization.Comparison(agreement, quantity, amount, 7.0)
            assert bool(authorization.budget_valuation_needed(compared)) is (
                all(flags) and quantity is None and amount is not None)

    @settings(max_examples=1000, deadline=None)
    @given(approved_quantity=st.one_of(st.none(), _ANY_FLOAT), approved_amount=st.one_of(st.none(), _ANY_FLOAT),
           quantity=_ANY_FLOAT, base=_ANY_FLOAT, evaluable=st.booleans(), valued=st.booleans())
    def test_the_size_rule_over_every_float(self, approved_quantity, approved_amount, quantity,
                                            base, evaluable, valued):
        base_value = authorization.BaseValue(base, evaluable) if valued else None
        if approved_quantity is not None:
            expected = approved_quantity == quantity
        elif approved_amount is not None and base_value is not None:
            expected = (evaluable and math.isfinite(approved_amount)
                        and base <= approved_amount * 1.01)
        else:
            expected = False
        assert bool(authorization.size_approved(approved_quantity, approved_amount, quantity,
                                                base_value)) is expected
