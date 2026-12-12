"""What an exit sends to the broker does not depend on which file the risk limits came from.

WHY THIS FILE EXISTS (BUG-89's exit safety)

    ``Trader.connect()`` now builds the risk gate from the trader.yaml the service was started
    with. For a service started with ``--config X`` and no TRADER_CONFIG that is a change: it
    used to judge with the limits of the file at the default path, and now judges with X's.
    Where X is the stricter file, opening orders that went out are refused.

    Limits gate OPENINGS. An exit - an order that reduces the position the broker reports -
    is never refusable by them, and this change must not have made one refusable, later,
    smaller, or different in any field. That is stated here by measurement: every kind of
    exit is driven through a started service, in every way a service is started and under a
    loose and a strict limits file, and what reached the broker is compared.

WHAT IS STATED

    * In every start the gate holds the limits of the file the service was started with (the
      premise: without it the rest would compare a file with itself).
    * An exit - a plain close, a partial close, the cover of a short, a close beside the
      operator's own stop, a strategy's close beside its own stop, a forex close, a protective
      stop, a resize trim - reaches the broker as the same order, field for field, with the
      same cancels beside it, whatever the start and whatever the limits; and it never asks
      for a margin preview. An exit that is held today (behind another owner's stop) is held
      the same way, and that stop is left working.
    * In the state the change newly creates - ``--config X``, X strict, the default file
      loose - every opening order is refused by X's limit and every exit still goes out.
      Once through the service's real entry point.
    * The control: the same opening order is taken under the loose file and refused under
      the strict one, in every start - the limits do decide something.
    * A position-crossing order: its reduction is the same order under either file; only its
      opening remainder follows the limits.
    * The same where the service's file is named by a name that begins with ``~`` and that no
      shell expanded (a file below a directory literally called ``~``; found in review):
      the limits in force are that file's, an opening follows them, an exit does not.

HOW

    tests/limits_file_harness.py: the real Container, constructor, ``connect()``, RPC handler,
    order path and ib_async; a scripted broker behind the socket that keeps every order as it
    arrived on the wire. One service per order.
"""
import pytest

import trader.trader_service as trader_service
from limits_file_harness import (
    CONFIG_FLAG, EXITS, FLIPS, LOOSE, MSFT, NVDA, OPENS, REFUSED_BY_THE_TIGHT_FILE, STANDARD, STARTS, TIGHT,
    TILDE_STARTS, Broker, drive, instrument, on_the_wire, said,
)
from trader_connect_harness import Stage

CONFIGURATIONS = [pytest.param(started, in_force, id=f'{started}; {"loose" if in_force == LOOSE else "strict"} limits')
                  for started in STARTS for in_force in (LOOSE, TIGHT)]
REFERENCE = (STANDARD, LOOSE)
# The state the change newly creates: the service is told its file with --config, that file is
# the strict one, and the file at the default path - which it used to judge with - is loose.
NEWLY_STRICT = (CONFIG_FLAG, TIGHT)


@pytest.fixture(scope='module')
def driven(tmp_path_factory):
    """(kind, name, how the service was started, the limit its file states) -> what happened.
    Every order is driven once, in a service of its own, and read by each test about it."""
    cache = {}

    def get(kind, name, started, in_force):
        key = (kind, name, started, in_force)
        if key not in cache:
            if kind == 'flip':
                send, stop_owner = FLIPS[name][0], 'manual'
            else:
                order = {'exit': EXITS, 'open': OPENS}[kind][name]
                send, stop_owner = order.send, order.stop_owner
            cache[key] = drive(tmp_path_factory.mktemp('service'), send, started, in_force, stop_owner)
        return cache[key]
    return get


class TestTheLimitsInForceAreThoseOfTheFileTheServiceWasStartedWith:
    @pytest.mark.parametrize('started, in_force', CONFIGURATIONS)
    def test_in_every_start(self, driven, started, in_force):
        """The premise of everything below. In two of the three starts the file at the
        default path states the OTHER limit."""
        assert driven('exit', 'a plain close', started, in_force).limit_in_force == in_force


class TestAnExitReachesTheBrokerWhateverTheLimitsFile:
    @pytest.mark.parametrize('started, in_force', CONFIGURATIONS)
    @pytest.mark.parametrize('name', list(EXITS))
    def test_it_is_the_same_order_with_the_same_cancels_beside_it(self, driven, name, started, in_force):
        order, got = EXITS[name], driven('exit', name, started, in_force)
        if order.reaches is None:               # held today: held the same way, and nothing is cancelled for it
            assert got.placed == [] and got.cancelled == []
            assert got.answer['success'] is False and 'DEFERRED' in got.answer['error']
        else:
            assert got.answer['success'] is True, got.answer
            assert got.orders() == [order.reaches]
            assert got.cancelled == list(order.displaces)
        assert got.previews == 0                # an exit is never margin-checked
        reference = driven('exit', name, *REFERENCE)
        assert (got.placed, got.cancelled, got.answer) == (reference.placed, reference.cancelled, reference.answer)

    def test_the_table_has_every_kind_of_exit_and_the_broker_was_really_sent_them(self, driven):
        """What the class rests on: the exits are not one order nine times, and "the same"
        is not "nothing"."""
        sent = [driven('exit', name, *REFERENCE) for name in EXITS]
        kinds = {order for each in sent for order in each.orders()}
        assert {(symbol, action) for symbol, _, action, _, _ in kinds} >= {
            ('MSFT', 'SELL'), ('AAPL', 'BUY'), ('AMD', 'SELL'), ('EUR', 'SELL')}
        assert {order_type for *_, order_type in kinds} == {'MKT', 'LMT', 'STP'}
        assert {security_type for _, security_type, *_ in kinds} == {'STK', 'CASH'}
        assert sum(bool(each.cancelled) for each in sent) == 3 and sum(not each.placed for each in sent) == 1


class TestInTheStateThatNewlyRefusesOpenings:
    """``--config X`` with no TRADER_CONFIG, X strict, the file at the default path loose.
    Before the change this service judged with the loose file."""

    @pytest.mark.parametrize('name', list(OPENS))
    def test_every_opening_order_is_refused_by_the_named_files_limit(self, driven, name):
        got = driven('open', name, *NEWLY_STRICT)
        assert got.limit_in_force == TIGHT
        assert got.answer['success'] is False and REFUSED_BY_THE_TIGHT_FILE in got.answer['error'], got.answer
        assert got.placed == [] and got.cancelled == []

    @pytest.mark.parametrize('name', [name for name, order in EXITS.items() if order.reaches is not None])
    def test_every_exit_still_reaches_the_broker(self, driven, name):
        order, got = EXITS[name], driven('exit', name, *NEWLY_STRICT)
        assert got.limit_in_force == TIGHT
        assert got.answer['success'] is True and got.orders() == [order.reaches], got.answer

    def test_through_the_services_own_entry_point(self, tmp_path, monkeypatch):
        """``python -m trader.trader_service --config named.yaml``, as a hand starts it: an
        opening order is refused by that file's limit, and then a close, a cover and a
        protective stop go out - on the same running service."""
        stage = Stage(tmp_path, monkeypatch)
        try:
            stage.write_config(max_open_orders=LOOSE, stores='default')
            named = stage.write_config(path=tmp_path / 'named.yaml', max_open_orders=TIGHT)
            stage.gateway = Broker()
            seen = {}

            async def orders():
                trader = stage.trader
                assert await stage.wait_until(lambda: trader.scheduler is not None)
                api = stage.endpoint('RPCServer').arguments['instance']
                seen['limit'] = trader.risk_gate.limits.max_open_orders
                seen['open'] = said(await api.place_order_simple(instrument(NVDA), 'BUY', None, 5, 181.6, market_order=False))
                seen['after the open'] = len(stage.gateway.placed)
                seen['close'] = said(await api.place_order_simple(instrument(MSFT), 'SELL', None, 25, None, market_order=True))
                seen['stop'] = said(await api.place_standalone_order(instrument(MSFT), 'SELL', 35, 'STP', aux_price=380.0))

            ended = stage.serve(trader_service, orders, simulation=False, debug=False, config=named)
            assert ended.code == 0 and set(seen) == {'limit', 'open', 'after the open', 'close', 'stop'}, (ended, seen)
            assert seen['limit'] == TIGHT
            assert seen['open']['success'] is False and REFUSED_BY_THE_TIGHT_FILE in seen['open']['error']
            assert seen['after the open'] == 0
            assert seen['close']['success'] is True and seen['stop']['success'] is True, seen
            sent = [(order['contract']['symbol'], order['order']['action'], float(order['order']['totalQuantity']),
                     order['order']['orderType']) for order in map(on_the_wire, stage.gateway.placed)]
            assert sent == [('MSFT', 'SELL', 25.0, 'MKT'), ('MSFT', 'SELL', 35.0, 'STP')]
            assert stage.gateway.cancelled == []
        finally:
            stage.close()


class TestAStartByANameThatBeginsWithATilde:
    """The service's file is named - in TRADER_CONFIG, or with ``--config`` - by a name that
    begins with ``~`` and that no shell expanded: a file below a directory literally called
    ``~``. ``Container.resolve()`` expands such a name on its way to the Trader, and with
    the limits read from what the Trader was handed they came from another file - here one
    that states the OTHER limit - where the Container and the limits loader open the name
    as it is written (found in review). In such a start too: the gate holds the limits of
    the file the service was started with, the strict file refuses every opening order and
    the loose one lets it through, and every exit is the order it is in the reference
    start, with the same cancels beside it, under either file."""

    FILES = [pytest.param(LOOSE, id='loose limits'), pytest.param(TIGHT, id='strict limits')]

    @pytest.mark.parametrize('in_force', FILES)
    @pytest.mark.parametrize('started', TILDE_STARTS)
    def test_the_gate_holds_the_limits_of_the_named_file(self, driven, started, in_force):
        assert driven('exit', 'a plain close', started, in_force).limit_in_force == in_force

    @pytest.mark.parametrize('in_force', FILES)
    @pytest.mark.parametrize('name', list(OPENS))
    @pytest.mark.parametrize('started', TILDE_STARTS)
    def test_an_opening_order_is_judged_by_the_named_file(self, driven, started, name, in_force):
        order, got = OPENS[name], driven('open', name, started, in_force)
        assert got.previews >= 1 and got.cancelled == []
        if in_force == TIGHT:
            assert got.answer['success'] is False and REFUSED_BY_THE_TIGHT_FILE in got.answer['error'], got.answer
            assert got.placed == []
        else:
            assert got.answer['success'] is True and got.orders() == [order.reaches], got.answer

    @pytest.mark.parametrize('in_force', FILES)
    @pytest.mark.parametrize('name', list(EXITS))
    @pytest.mark.parametrize('started', TILDE_STARTS)
    def test_an_exit_is_the_same_order_with_the_same_cancels_beside_it(self, driven, started, name, in_force):
        order, got, reference = EXITS[name], driven('exit', name, started, in_force), driven('exit', name, *REFERENCE)
        if order.reaches is None:               # held today: held the same way
            assert got.placed == [] and got.cancelled == [] and 'DEFERRED' in got.answer['error']
        else:
            assert got.answer['success'] is True and got.orders() == [order.reaches], got.answer
        assert got.previews == 0
        assert (got.placed, got.cancelled, got.answer) == (reference.placed, reference.cancelled, reference.answer)

    @pytest.mark.parametrize('started', TILDE_STARTS)
    def test_the_directory_called_tilde_does_not_outlive_the_service(self, tmp_path, started):
        """Left behind in pytest's temporary tree, a directory of that name is one
        ``rm -rf ~``, typed there, away from somebody's home directory."""
        got = drive(tmp_path, EXITS['a plain close'].send, started, LOOSE)
        assert got.answer['success'] is True and got.limit_in_force == LOOSE
        assert (tmp_path / 'home' / 'cfg' / 'named.yaml').is_file()             # the start did make its files here
        assert not (tmp_path / '~').exists()


class TestAnOpeningOrderIsJudgedByTheFileTheServiceWasStartedWith:
    @pytest.mark.parametrize('started, in_force', CONFIGURATIONS)
    @pytest.mark.parametrize('name', list(OPENS))
    def test_the_strict_file_refuses_it_and_the_loose_one_lets_it_through(self, driven, name, started, in_force):
        """The control: a limits file decides something, so "an exit is the same under either"
        is a statement. And the file that decides is the started one, in every start."""
        order, got = OPENS[name], driven('open', name, started, in_force)
        assert got.limit_in_force == in_force
        assert got.previews >= 1                # it was judged as an opening: margin first
        assert got.cancelled == []
        if in_force == TIGHT:
            assert got.answer['success'] is False and REFUSED_BY_THE_TIGHT_FILE in got.answer['error'], got.answer
            assert got.placed == []
        else:
            assert got.answer['success'] is True, got.answer
            assert got.orders() == [order.reaches]


class TestAPositionCrossingOrder:
    @pytest.mark.parametrize('started, in_force', CONFIGURATIONS)
    @pytest.mark.parametrize('name', list(FLIPS))
    def test_the_reduction_is_the_same_order_and_only_the_remainder_follows_the_limits(self, driven, name, started, in_force):
        _, reduction, opening = FLIPS[name]
        got, reference = driven('flip', name, started, in_force), driven('flip', name, *REFERENCE)
        assert got.limit_in_force == in_force
        assert got.answer['success'] is True and got.orders()[0] == reduction, got.answer
        assert got.placed[0] == reference.placed[0] and got.cancelled == reference.cancelled
        assert got.answer['outcome']['reduction'] == reference.answer['outcome']['reduction']
        remainder = got.answer['outcome']['opening']
        if in_force == TIGHT:
            assert got.orders() == [reduction]
            assert remainder['status'] == 'REJECTED' and 'max open orders exceeded' in remainder['error'], remainder
        else:
            assert got.orders() == [reduction, opening] and remainder['status'] == 'SUBMITTED', remainder
