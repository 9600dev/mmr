"""Which IB data farms are broken, and the one alert there is while the gateway
itself cannot reach IBKR: ``trader.trading.ib_farms.FarmStatus`` against a
model, for every sequence of farm messages.

Measured on the paper gateway 2026-12-09 with the gateway's internet cut for
five minutes: every status flag read healthy, the liveness probe was answered
locally, and IB's own "connectivity lost" arrived forty seconds AFTER the
network came back. For those five minutes the farm messages were the only
signal. So the tracker must not lose a broken farm, must not keep a restored
one, and must say "every class has been down for a minute" once - and "it no
longer is" once, and only when that is true.

THE HARMS

* A farm the gateway reported broken disappears from the list without the
  gateway having said it is OK (2119 "is connecting" is not OK; another
  farm's OK is not this farm's; another class's OK is not this class's). The
  operator is told the feed is healthy while it is not.
* A farm the gateway said is OK stays listed. The alert that is the only
  signal during a real outage is then raised by a hiccup, and gets ignored.
* The outage clock is restarted by a repeated message, or runs from the wrong
  farm, so the minute that makes the alert never elapses - or elapses early.
* The alert is said more than once per spell, or "no longer" is said while
  every class is still down.

THE MODEL is written here, independently of the implementation: a dict of
``(class, farm name) -> the instant it was first reported broken`` and one
flag. Nothing in it is imported from ``ib_farms`` except the public codes.
"""
from __future__ import annotations

from typing import Dict, List, Optional, Tuple

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule

from trader.trading.ib_farms import ALL_CLASSES_DOWN_ALERT_S, FarmStatus, farm_name

# The spec's own table, written out (IB's message codes), not read from the module.
MARKET, HISTORY, SECDEF = 'market data', 'historical data', 'security definitions'
BROKEN_CODE = {MARKET: 2103, HISTORY: 2105, SECDEF: 2157}
# "OK" and "inactive but should be available upon demand" end a broken spell.
OK_CODES = {2104: MARKET, 2108: MARKET, 2106: HISTORY, 2107: HISTORY, 2158: SECDEF}
CONNECTING = 2119                                   # what a farm says between broken and OK
NOT_FARM_CODES = [1100, 1101, 1102, 10197, 2109, 2110, 2150, 200, 162, 321, 0, -1]
FARMS = {MARKET: ['usfarm', 'afarm', 'cashfarm', ''],           # '' = a message that names no farm
         HISTORY: ['ushmds', 'apachmds', ''],
         SECDEF: ['secdefil', '']}
ALERT_AFTER = 60.0

Key = Tuple[str, str]


def _broken_message(kind: str, name: str) -> str:
    text = {MARKET: 'Market data farm connection is broken', HISTORY: 'HMDS data farm connection is broken',
            SECDEF: 'Sec-def data farm connection is broken'}[kind]
    return f'{text}:{name}' if name else text


def _ok_message(code: int, name: str) -> str:
    text = {2104: 'Market data farm connection is OK',
            2108: 'Market data farm connection is inactive but should be available upon demand',
            2106: 'HMDS data farm connection is OK',
            2107: 'HMDS data farm connection is inactive but should be available upon demand',
            2158: 'Sec-def data farm connection is OK'}[code]
    return f'{text}:{name}' if name else text


class Model:
    """What an operator reading the gateway's messages would write down."""

    def __init__(self) -> None:
        self.down: Dict[Key, float] = {}
        self.said: Dict[Key, str] = {}
        self.alerted = False

    def broken(self, kind: str, name: str, message: str, now: float) -> None:
        self.down.setdefault((kind, name), now)             # a repeat is not a new outage
        self.said[(kind, name)] = message

    def ok(self, kind: str, name: str) -> None:
        for key in [key for key in self.down if key[0] == kind and (name == '' or key[1] == name)]:
            del self.down[key]
            del self.said[key]

    def reset(self) -> None:
        self.down.clear()
        self.said.clear()
        self.alerted = False

    def names(self) -> List[str]:
        return sorted({name or f'code {BROKEN_CODE[kind]}' for kind, name in self.down})

    def every_class_down_for(self, now: float) -> Optional[float]:
        since = []
        for kind in (MARKET, HISTORY, SECDEF):
            starts = [start for (k, _), start in self.down.items() if k == kind]
            if not starts:
                return None
            since.append(min(starts))                       # a class is down from its FIRST broken farm ...
        return max(0.0, now - max(since))                   # ... and all of them from the LAST class to go

    def first_message_by_code(self) -> Dict[int, str]:
        out: Dict[int, str] = {}
        for kind in (MARKET, HISTORY, SECDEF):
            keys = [key for key in self.down if key[0] == kind]
            if keys:
                earliest = min(self.down[key] for key in keys)
                # with two farms of a class broken at the same instant either message is "the first"
                out[BROKEN_CODE[kind]] = {self.said[key] for key in keys if self.down[key] == earliest}
        return out

    def alert(self, now: float) -> Optional[str]:
        outage = self.every_class_down_for(now)
        if outage is not None and outage >= ALERT_AFTER:
            if not self.alerted:
                self.alerted = True
                return 'lost'
            return None
        if outage is None and self.alerted:
            self.alerted = False
            return 'back'
        return None


def _agree(farms: FarmStatus, model: Model, now: float) -> None:
    assert farms.down() == model.names()
    assert farms.every_class_down_for(now) == model.every_class_down_for(now)
    by_code, expected = farms.by_code(), model.first_message_by_code()
    assert set(by_code) == set(expected)
    for code, message in by_code.items():
        assert message in expected[code]


def test_the_alert_delay_is_one_minute():
    assert ALL_CLASSES_DOWN_ALERT_S == ALERT_AFTER


# --------------------------------------------------------------------------- the state machine

class FarmMachine(RuleBasedStateMachine):
    """Every interleaving of broken / OK / connecting / unrelated messages,
    time passing, the pulse asking for the alert, and a new connection."""

    @initialize()
    def start(self) -> None:
        self.farms = FarmStatus()
        self.model = Model()
        self.now = 1_000.0
        self.lost = 0
        self.back = 0

    @rule(kind=st.sampled_from([MARKET, HISTORY, SECDEF]), data=st.data())
    def a_farm_is_reported_broken(self, kind, data) -> None:
        name = data.draw(st.sampled_from(FARMS[kind]))
        message = _broken_message(kind, name)
        assert self.farms.note(BROKEN_CODE[kind], message, self.now) is True
        self.model.broken(kind, name, message, self.now)

    @rule(code=st.sampled_from(sorted(OK_CODES)), data=st.data())
    def a_farm_is_reported_ok(self, code, data) -> None:
        kind = OK_CODES[code]
        name = data.draw(st.sampled_from(FARMS[kind]))
        assert self.farms.note(code, _ok_message(code, name), self.now) is True
        self.model.ok(kind, name)

    @rule(data=st.data())
    def a_farm_says_it_is_connecting(self, data) -> None:
        name = data.draw(st.sampled_from(FARMS[MARKET] + FARMS[HISTORY] + FARMS[SECDEF]))
        before = self.farms.down()
        assert self.farms.note(CONNECTING, f'Market data farm is connecting:{name}', self.now) is False
        assert self.farms.down() == before, '"is connecting" ended a broken spell'

    @rule(code=st.sampled_from(NOT_FARM_CODES), data=st.data())
    def something_that_is_not_a_farm_message_arrives(self, code, data) -> None:
        name = data.draw(st.sampled_from(['usfarm', 'ushmds', 'secdefil', '']))
        before = self.farms.down()
        assert self.farms.note(code, f'anything at all:{name}', self.now) is False
        assert self.farms.down() == before

    @rule(seconds=st.sampled_from([0.5, 1.0, 29.0, 30.0, 31.0, 59.0, 60.0, 61.0, 300.0]))
    def time_passes(self, seconds) -> None:
        self.now += seconds

    @rule()
    def the_pulse_asks_whether_to_say_something(self) -> None:
        said = self.farms.alert(self.now)
        assert said == self.model.alert(self.now)
        if said == 'lost':
            self.lost += 1
            assert self.farms.every_class_down_for(self.now) >= ALERT_AFTER
        if said == 'back':
            self.back += 1
            assert self.farms.every_class_down_for(self.now) is None, (
                '"no longer all broken" was said while every class still has a broken farm')

    @rule()
    def a_new_connection_is_made(self) -> None:
        self.farms.reset()
        self.model.reset()
        self.lost = self.back = 0

    @invariant()
    def the_tracker_and_the_model_agree(self) -> None:
        _agree(self.farms, self.model, self.now)

    @invariant()
    def lost_and_back_alternate(self) -> None:
        # one of each per spell: never two "lost" without a "back" between them
        assert self.lost - self.back in (0, 1)

    @precondition(lambda self: self.model.every_class_down_for(self.now) is None)
    @invariant()
    def with_a_class_fully_up_there_is_no_outage_clock(self) -> None:
        assert self.farms.every_class_down_for(self.now + 10_000.0) is None


FarmMachine.TestCase.settings = settings(max_examples=200, stateful_step_count=30, deadline=None)
TestFarmMachine = FarmMachine.TestCase


# ------------------------------------------------------- the same statement over whole timelines

_KINDS = st.sampled_from([MARKET, HISTORY, SECDEF])
_EVENT = st.one_of(
    st.tuples(st.just('broken'), _KINDS, st.integers(0, 3)),
    st.tuples(st.just('ok'), st.sampled_from(sorted(OK_CODES)), st.integers(0, 3)),
    st.tuples(st.just('connecting'), _KINDS, st.integers(0, 3)),
    st.tuples(st.just('other'), st.sampled_from(NOT_FARM_CODES), st.integers(0, 3)),
    st.tuples(st.just('wait'), st.sampled_from([1, 20, 30, 59, 60, 61, 90]), st.just(0)),
    st.tuples(st.just('pulse'), st.just(0), st.just(0)),
)


@settings(max_examples=1000, deadline=None)
@given(st.lists(_EVENT, max_size=60))
def test_for_any_timeline_the_list_the_clock_and_the_alert_are_the_models(events):
    farms, model, now = FarmStatus(), Model(), 0.0
    for what, which, index in events:
        if what == 'broken':
            name = FARMS[which][index % len(FARMS[which])]
            message = _broken_message(which, name)
            assert farms.note(BROKEN_CODE[which], message, now) is True
            model.broken(which, name, message, now)
        elif what == 'ok':
            kind = OK_CODES[which]
            name = FARMS[kind][index % len(FARMS[kind])]
            assert farms.note(which, _ok_message(which, name), now) is True
            model.ok(kind, name)
        elif what == 'connecting':
            name = FARMS[which][index % len(FARMS[which])]
            assert farms.note(CONNECTING, f'Market data farm is connecting:{name}', now) is False
        elif what == 'other':
            assert farms.note(which, 'not a farm message:usfarm', now) is False
        elif what == 'wait':
            now += which
        else:
            assert farms.alert(now) == model.alert(now)
        _agree(farms, model, now)


@given(st.lists(st.tuples(_KINDS, st.integers(0, 2), st.integers(0, 600)), min_size=1, max_size=12),
       st.integers(0, 2_000))
def test_the_outage_runs_from_the_moment_the_last_class_lost_its_first_farm(reports, later):
    """However many farms of a class break, and in whatever order they are
    reported and repeated: every class is down from the instant the LAST class
    had its FIRST farm reported broken."""
    farms = FarmStatus()
    first: Dict[str, float] = {}
    for kind, index, at in sorted(reports, key=lambda report: report[2]):
        name = FARMS[kind][index % len(FARMS[kind])]
        farms.note(BROKEN_CODE[kind], _broken_message(kind, name), float(at))
        first.setdefault(kind, float(at))
    now = max(at for _, _, at in reports) + later
    if len(first) < 3:
        assert farms.every_class_down_for(now) is None and farms.alert(now) is None
    else:
        assert farms.every_class_down_for(now) == now - max(first.values())
        assert farms.alert(now) == ('lost' if now - max(first.values()) >= ALERT_AFTER else None)


_SPELL_STEP = st.one_of(
    st.tuples(st.just('ok'), _KINDS, st.integers(0, 2)),
    st.tuples(st.just('broken'), _KINDS, st.integers(0, 2)),
    st.tuples(st.just('wait'), st.just(MARKET), st.sampled_from([1, 10, 30, 59, 60, 61])),
    st.tuples(st.just('pulse'), st.just(MARKET), st.just(0)),
)


@settings(max_examples=600, deadline=None)
@given(starts=st.fixed_dictionaries({kind: st.lists(st.integers(0, 150), min_size=1, max_size=3)
                                     for kind in (MARKET, HISTORY, SECDEF)}),
       steps=st.lists(_SPELL_STEP, max_size=25))
def test_during_and_after_a_full_outage_each_announcement_is_made_once_and_is_true(starts, steps):
    """Start where it matters: every class already has a broken farm (one to
    three of them, broken at different instants). Then farms recover and break
    again in any order while the pulse keeps asking. 'lost' is said once per
    spell and only after a full minute of every class being down; 'no longer'
    is said once, and only when some class really has no broken farm left."""
    farms, model = FarmStatus(), Model()
    named = {kind: [name for name in FARMS[kind] if name] for kind in FARMS}
    reports = sorted((at, kind, named[kind][index % len(named[kind])])
                     for kind, instants in starts.items() for index, at in enumerate(instants))
    for at, kind, name in reports:
        farms.note(BROKEN_CODE[kind], _broken_message(kind, name), float(at))
        model.broken(kind, name, _broken_message(kind, name), float(at))
    now = float(reports[-1][0])
    said = []
    for what, kind, value in steps:
        if what == 'wait':
            now += value
        elif what == 'ok':
            name = named[kind][value % len(named[kind])]
            code = {MARKET: 2104, HISTORY: 2106, SECDEF: 2158}[kind]
            farms.note(code, _ok_message(code, name), now)
            model.ok(kind, name)
        elif what == 'broken':
            name = named[kind][value % len(named[kind])]
            farms.note(BROKEN_CODE[kind], _broken_message(kind, name), now)
            model.broken(kind, name, _broken_message(kind, name), now)
        else:
            announcement = farms.alert(now)
            assert announcement == model.alert(now)
            if announcement == 'lost':
                assert model.every_class_down_for(now) >= ALERT_AFTER
            if announcement == 'back':
                assert model.every_class_down_for(now) is None
            if announcement:
                said.append(announcement)
        _agree(farms, model, now)
    assert said == (['lost', 'back'] * len(said))[:len(said)], 'one of each per spell, in turn'


@given(st.text(max_size=40), st.text(alphabet=st.characters(blacklist_characters=':'), max_size=20))
def test_the_farm_is_whatever_follows_the_last_colon(prefix, name):
    assert farm_name(f'{prefix}:{name}') == name.strip()
    assert farm_name(name) == ''                            # no colon: the message names no farm


# ------------------------------------------------------------------------ pinned counterexamples

def test_pinned_a_repeated_broken_message_does_not_restart_the_clock():
    """(Wrong implementation: the repeat overwrites the first report's
    instant.) A single-farm class repeats its message every few seconds while
    it is down; if each repeat restarted the clock the minute would never
    elapse and the alert would never be raised."""
    farms = FarmStatus()
    farms.note(2103, 'Market data farm connection is broken:usfarm', 0.0)
    farms.note(2105, 'HMDS data farm connection is broken:ushmds', 5.0)
    farms.note(2157, 'Sec-def data farm connection is broken:secdefil', 10.0)
    for at in (20.0, 35.0, 50.0, 65.0):
        farms.note(2157, 'Sec-def data farm connection is broken:secdefil', at)
        assert farms.every_class_down_for(at) == at - 10.0
    assert farms.alert(69.0) is None
    assert farms.alert(70.0) == 'lost'
    # ... nor does a repeat make a later farm "the first of its class"
    farms.note(2103, 'Market data farm connection is broken:afarm', 80.0)
    farms.note(2103, 'Market data farm connection is broken:usfarm', 90.0)
    assert farms.by_code()[2103] == 'Market data farm connection is broken:usfarm'


def test_pinned_no_longer_is_not_said_while_every_class_still_has_a_broken_farm():
    """(Wrong implementation: 'back' whenever the outage clock reads under a
    minute.) The first farm of a class recovers while a second one of that
    class, broken later, is still down: the clock restarts from the second,
    and nothing has ended."""
    farms = FarmStatus()
    farms.note(2103, 'Market data farm connection is broken:usfarm', 0.0)
    farms.note(2105, 'HMDS data farm connection is broken:ushmds', 0.0)
    farms.note(2157, 'Sec-def data farm connection is broken:secdefil', 0.0)
    farms.note(2103, 'Market data farm connection is broken:afarm', 100.0)
    assert farms.alert(100.0) == 'lost'
    farms.note(2104, 'Market data farm connection is OK:usfarm', 110.0)
    assert farms.down() == ['afarm', 'secdefil', 'ushmds']
    assert farms.every_class_down_for(110.0) == 10.0
    assert farms.alert(110.0) is None, 'every class still has a broken farm'
    assert farms.alert(159.0) is None
    assert farms.alert(160.0) is None, 'the same spell: it was already said'
    farms.note(2104, 'Market data farm connection is OK:afarm', 170.0)
    assert farms.alert(170.0) == 'back'
    assert farms.alert(171.0) is None


@pytest.mark.parametrize('code', sorted(OK_CODES))
def test_pinned_each_ok_code_ends_only_its_own_class(code):
    farms = FarmStatus()
    for kind in (MARKET, HISTORY, SECDEF):
        farms.note(BROKEN_CODE[kind], _broken_message(kind, FARMS[kind][0]), 0.0)
    farms.note(code, _ok_message(code, ''), 1.0)            # names no farm: speaks for its class
    remaining = [FARMS[kind][0] for kind in (MARKET, HISTORY, SECDEF) if kind != OK_CODES[code]]
    assert farms.down() == sorted(remaining)


@pytest.mark.parametrize('text', ['', None])
def test_pinned_a_broken_code_that_arrives_with_no_text_is_still_a_broken_farm(text):
    """The class is known from the code alone: the farm is shown by its code,
    and its message is recorded as empty rather than invented."""
    farms = FarmStatus()
    assert farms.note(2105, text, 0.0) is True
    assert farms.down() == ['code 2105']
    assert farms.by_code() == {2105: ''}
    assert farms.note(2106, text, 1.0) is True              # an OK with no text speaks for its class
    assert farms.down() == [] and farms.by_code() == {}
