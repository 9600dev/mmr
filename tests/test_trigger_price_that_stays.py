"""``{"price": "BTC", "above": 49900, "for": "5m"}``: the price gets there and is not under it again for five minutes.

An LLM wrote it so on 2026-12-25 and was told that "for" is not understood beside "price"; the help had no word of how to
say it. Said with "after" and "unless" at one level it had a hole: at 200 a price is above 200 and below it, so one that
only touched it and fell back never went below, and had "stayed".
"""

import itertools
import json
import re
import tempfile
import time
from pathlib import Path

import pytest
from hypothesis import given, settings, strategies as st

import test_trigger_histories as histories
from test_trigger_book import _add, _price, book, T0  # noqa: F401 - the fixture
from test_trigger_service import _soon, AAPL, mmr, served  # noqa: F401 - the fixtures
from trader.triggers import cli, conditions
from trader.triggers.book import TriggerBook
from trader.triggers.conditions import leaves, parse

STAYS = {'price': 'F', 'above': 10, 'for': '5m'}


def _goes(book, *prices):
    """Prices as (minute, price), a look at the clock in every minute; the minutes in which it fired."""
    fired, prices = [], dict(prices)
    for half in range(0, 41):
        minute = half / 2
        found = _price(book, T0 + 60 * minute, prices[minute]) if minute in prices else []
        found += book.tick(T0 + 60 * minute + 10, T0 + 60 * minute + 10)          # what did not happen is told some seconds later
        fired += [minute] * bool(found)
    return fired


@pytest.mark.parametrize('when, prices, fired', [
    (STAYS, [(0, 9), (1, 10.5), (3, 11)], [6]),
    (STAYS, [(0, 9), (1, 10), (3, 10)], [6]),                                    # at the level it is there, and stays there
    (STAYS, [(0, 9), (1, 10.5), (3, 9.99)], []),
    (STAYS, [(0, 9), (1, 10), (2, 9)], []),                                      # it only touched it
    (STAYS, [(0, 9), (1, 10.5), (3, 9.9), (4, 10.1)], [9]),                      # and begins anew
    (STAYS, [(0, 9), (1, 10.5), (3, 10), (4, 10.2)], [6]),                       # back at the level is not under it
    (STAYS, [(0, 11), (1, 12)], []),                                             # it was there before anybody asked, as without a time
    (STAYS, [(0, 11), (1, 9), (2, 10)], [7]),
    ({'price': 'F', 'below': 10, 'for': '2m'}, [(0, 11), (1, 10), (2, 11)], []),
    ({'price': 'F', 'below': 10, 'for': '2m'}, [(0, 11), (1, 10), (2, 10), (2.5, 9)], [3])])
def test_it_gets_there_and_stays(book, when, prices, fired):  # noqa: F811
    _add(book, when=when)
    assert _goes(book, *prices) == fired


def test_it_is_one_of_several_and_repeats(book):  # noqa: F811
    _add(book, when={'any': [STAYS, {'price': 'F', 'below': 5}]}, repeat=True, cooldown_s=1)
    assert _goes(book, (0, 9), (1, 10.5), (8, 4), (9, 11)) == [6, 8, 14]


def test_every_way_of_ten_prices(book, tmp_path):  # noqa: F811
    """Against the rule said in plain words, for every sequence of a price under, at and over the level."""
    for number, way in enumerate(itertools.product((9, 10, 11), repeat=5)):
        ours = TriggerBook(str(tmp_path / f'{number}.sqlite'))
        _add(ours, when={'price': 'F', 'above': 10, 'for': '2m'})
        got = [minute for minute in _goes(ours, *enumerate(way))][:1]
        ours.close()
        started = [minute for minute in range(1, 5) if way[minute] >= 10 > way[minute - 1]]
        wanted = [minute + 2 for minute in started if all(price >= 10 for price in way[minute:minute + 2])      # at the second minute itself: the time is up first,
                  and not (minute + 2 < 5 and way[minute + 2] < 10)][:1]                                          # or the price is under it in the same second
        assert got == wanted, way


@pytest.mark.parametrize('document, says', [
    ({'price': 'F', 'falls_pct': 1, 'for': '5m'}, 'how long a price stays'), ({'price': 'F', 'moves_pct': 1, 'within': '5m', 'for': '5m'}, 'how long a price stays|not understood'),
    ({'price': 'F', 'above': 10, 'for': 'soon'}, '"for" is a number of seconds'), ({'price': 'F', 'above': 10, 'for': '8d'}, 'at most 7d'),
    ({'price': 'F', 'above': 10, 'within': '5m', 'for': '5m'}, 'has no "within"'), ({'price': 'F', 'for': '5m'}, 'state one of'),
    ({'on': STAYS, 'while': {'price': 'SPY', 'above': 700}}, 'one thing that happens'), ({'on': {'signal': 'any'}, 'while': STAYS}, "'for' is not understood"),
    ({'count': STAYS, 'times': 2, 'within': '1h'}, 'one thing that happens')])
def test_what_it_cannot_be(document, says):
    with pytest.raises(ValueError, match=says):
        parse(document)


def test_both_halves_are_of_the_one_contract():
    tree = parse({'price': 'MES', 'above': 7000, 'for': '5m', 'sectype': 'FUT', 'expiration': '2027-03'})
    there, gone = leaves(tree)
    assert there.listing == gone.listing == (('sectype', 'FUT'), ('expiration', '2027-03')) and (there.test, gone.test, tree.within) == ('above', 'below', 300.0)
    assert conditions.stand_against(tree) == {gone.index} and conditions.stand_against(parse({'any': [STAYS, {'price': 'F', 'below': 9}]})) == {1}


@pytest.mark.parametrize('typed, document, words', [
    ('AAPL above 200 for 5m', {'price': 'AAPL', 'above': 200, 'for': '5m'}, 'AAPL above 200 for 5m'),
    ('AAPL below 1,250.5 for 1h30m', {'price': 'AAPL', 'below': 1250.5, 'for': '1h30m'}, 'AAPL below 1250.5 for 1h30m')])
def test_it_is_typed_and_said(typed, document, words):
    assert cli._price(typed) == document and cli.document_in_words(document) == words
    assert cli.document_in_words({**document, 'for': 90}) == words.rpartition(' ')[0] + ' 90s'
    assert cli.document_in_words({'then': [document, {'order': 'filled'}], 'within': '2h'}).startswith(words + ', then ')


# ── beside something of which no price comes ─────────────────────────────────

XYZ = {'price': 'XYZ', 'below': 10}


@pytest.mark.parametrize('when, fires', [
    ({'any': [STAYS, XYZ]}, True), ({'any': [XYZ, STAYS]}, True), ({'any': [STAYS, {**XYZ, 'for': '1m'}]}, True),
    ({'any': [STAYS, {'then': [XYZ, STAYS], 'within': '1h', 'same_symbol': False}]}, True),
    # that XYZ was not under ten is not known of a price that never came, and is not said
    ({'after': {'price': 'F', 'above': 10}, 'unless': XYZ, 'within': '5m', 'same_symbol': False}, False), ({'no': XYZ, 'for': '5m'}, False)])
def test_a_price_that_never_comes_stands_in_the_way_of_what_is_about_it_alone(book, when, fires):  # noqa: F811
    """AAPL stayed for its five minutes, and the trigger said nothing until it expired, for XYZ had no price (a review, 2026-12-25)."""
    tree = parse(when)
    listings = {str(leaf.index): {'conId': 5 if leaf.subject == 'F' else 6} for leaf in leaves(tree)}
    _add(book, when=when, listings=listings)
    assert _goes(book, (0, 9), (1, 10.5), (3, 11)) == ([6] if fires else [])


# ── the call ─────────────────────────────────────────────────────────────────

def test_the_call_tells_of_it_in_the_past(served, mmr):  # noqa: F811
    """It got to 200, stayed, and had fallen to 198 when somebody heard of it: "AAPL is at 200" was what they were told."""
    served.feed.first = {'AAPL': 199.0}
    added = mmr('add', 'x', '--price', 'AAPL above 200 for 1s', '--expires', '1h')
    assert added['notes'] == ['AAPL (NYSE, USD) is at 199'] and added['fires_when'] == 'AAPL above 200 for 1s'      # not "below 200 already"
    assert [each['price'] for each in mmr('list')['triggers'][0]['prices']] == [199.0]                            # one price, once
    listing = served.feed.wanted[AAPL]
    served.feed.price(listing, 200.0)
    served.feed.price(listing, 201.0)
    assert _soon(lambda: served.service.book.active() == [], 10)
    served.feed.price(listing, 198.0)
    signal = mmr('wait', '--timeout', '10')['signals'][0]
    got, stayed = signal['what']
    assert re.fullmatch(r'AAPL got to 200 USD at 20\S+ \(was 199\)', got) and re.fullmatch(r'no AAPL below 200 from then to 20\S+', stayed)
    assert signal['condition'] == 'AAPL above 200 for 1s'


# ── what the reviews of it found ─────────────────────────────────────────────

SPY = {'price': 'SPY', 'above': 550}
SPY_UNLESS_XYZ = {'after': SPY, 'unless': XYZ, 'within': '1m', 'same_symbol': False}


def _of(book, when, numbers, **more):
    """A trigger on several instruments; a price or a look at the clock at a moment in minutes; the minutes in which it fired."""
    listings = {str(leaf.index): {'conId': numbers[leaf.subject]} for leaf in leaves(parse(when))}
    _add(book, when=when, listings=listings, **more)

    def goes(*prices):
        fired = []
        for half in range(0, 41):
            minute, found = half / 2, []
            for at, symbol, price in prices:
                if at == minute:
                    found += _price(book, T0 + 60 * minute, price, numbers[symbol], symbol)
            found += book.tick(T0 + 60 * minute + 10, T0 + 60 * minute + 10)
            fired += [minute] * bool(found)
        return fired
    return goes


@pytest.mark.parametrize('spy', [[], [(0, 'SPY', 500)], [(0, 'SPY', 500), (2, 'SPY', 551)]])
def test_a_branch_that_cannot_be_judged_holds_up_no_other(book, spy):  # noqa: F811
    """"SPY goes over 550 and XYZ not under 10 for a minute", with no price of XYZ: also once that has begun, F is told of (158, a second time)."""
    goes = _of(book, {'any': [STAYS, SPY_UNLESS_XYZ]}, {'F': 5, 'SPY': 6, 'XYZ': 7})
    assert goes((0, 'F', 9), (1, 'F', 10.5), *spy) == [6]


def test_what_could_not_be_judged_is_told_when_the_first_price_comes(book):  # noqa: F811
    """Long after it was due, as before, and with the time of which nobody can say anything."""
    goes = _of(book, SPY_UNLESS_XYZ, {'SPY': 6, 'XYZ': 7})
    assert goes((0, 'SPY', 500), (2, 'SPY', 551), (15, 'XYZ', 12)) == [15]
    signal = book.take('default', T0 + 1300)[0]['signals'][0]
    assert [each['of'] for each in signal['found'][0]['not_known']] == ['XYZ']


def test_a_price_that_trembles_beside_one_that_stays(book):  # noqa: F811
    """At 300 crossings of G what had begun for F was forgotten, for no more is kept: F stayed for its hour and nobody was told (161)."""
    when = {'any': [{'price': 'F', 'above': 10, 'for': '1h'}, {'price': 'G', 'above': 10, 'for': '1h'}]}
    _add(book, when=when, expires_s=7200, listings={'0': {'conId': 5}, '1': {'conId': 5}, '2': {'conId': 6}, '3': {'conId': 6}})
    _price(book, T0 + 1, 9.0)
    _price(book, T0 + 2, 10.5)
    for number in range(1, 1601):
        assert _price(book, T0 + 2 * number, 9.0 + 2 * (number % 2), 6, 'G') == []
    trigger, = book.active()
    assert len(trigger.happened) == 1 == book.db.execute('SELECT COUNT(*) FROM happened').fetchone()[0]
    assert book.tick(T0 + 3650, T0 + 3650) == ['t'] and trigger.dropped == 0


def test_a_level_that_is_never_held_loses_nothing(book):  # noqa: F811
    """320 crossings, none of which stayed: an empty call said that twenty signals were dropped (161)."""
    _add(book, when=STAYS)
    for number in range(701):                                                # and is under it at the end
        _price(book, T0 + 1 + number, 9.0 + 2 * (number % 2))
    assert book.active()[0].dropped == 0 and book.tick(T0 + 3700, T0 + 3700) == [] and book.active() == []
    assert 'dropped' not in (book.take('default', T0 + 3701)[0] or {})


_STAYING = st.builds(lambda symbol, test, long: {'price': symbol, test: 100, 'for': long}, st.sampled_from(['F', 'G']), st.sampled_from(['above', 'below']), st.integers(3, 40))
_SAID = st.builds(lambda symbol, one, other, long: {'after': {'price': symbol, one: 100}, 'unless': {'price': symbol, other: 97}, 'within': long}, st.sampled_from(['F', 'G']), st.sampled_from(['above', 'below']),
                  st.sampled_from(['above', 'below']), st.integers(3, 40))
_WITH = st.one_of(_STAYING, _SAID, st.builds(lambda one, other: {'any': [one, other]}, st.one_of(_STAYING, _SAID), st.one_of(histories._PRICE, _STAYING, st.just(histories.A))),
                  st.builds(lambda how, one, other, within: {how: [one, other], 'within': within, 'same_symbol': False}, st.sampled_from(['all', 'then']), st.one_of(_STAYING, _SAID),
                            st.one_of(histories._PRICE, _STAYING), st.integers(100, 160)))


@settings(max_examples=250, deadline=None)
@given(_WITH, histories._STEPS, st.sampled_from([0, 15]))
def test_what_is_forgotten_changes_nothing(when, steps, cooldown):
    """What ended is thrown away at once; kept and compared, as before, it tells the same."""
    now = histories._tells(when, steps, cooldown, False)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(TriggerBook, '_ends_what_waited', lambda self, trigger, leaves, at: leaves)
        assert histories._tells(when, steps, cooldown, False) == now


@settings(max_examples=100, deadline=None)
@given(_WITH, histories._STEPS, st.sampled_from([0, 15]))
def test_a_disk_that_fails_changes_nothing_of_it(when, steps, cooldown):
    assert histories._tells(when, steps, cooldown, True) == histories._tells(when, steps, cooldown, False)


def test_a_stream_that_cannot_be_had_holds_up_no_other(served, mmr):  # noqa: F811
    """The limit of streams was reached, another agent asked for one more, and all that waited for a price to stay was held up until it expired (160)."""
    served.feed.first = {'AAPL': 199.0}
    mmr('add', 'x', '--price', 'AAPL above 200 for 1s', '--expires', '1h')
    mmr('add', 'dark', '--as', 'other', '--price', 'DARK above 1', '--expires', '1h')
    assert _soon(lambda: 'prices' in served.service.trouble)
    served.feed.price(served.feed.wanted[AAPL], 201.0)
    assert _soon(lambda: [each.name for each in served.service.book.active()] == ['dark'], 10)
    assert 'DARK' in mmr('list')['trouble']['prices']                        # and it is still said


def test_one_that_had_a_price_and_lost_its_stream_holds_them_up(served, mmr):  # noqa: F811
    """Of that one it is not known where it went: nothing is said not to have happened, as before."""
    served.feed.first = {'AAPL': 199.0}
    mmr('add', 'x', '--price', 'AAPL above 200 for 1s', '--expires', '1h')
    served.feed.renew = lambda: {AAPL: 'the stream ended'}
    assert _soon(lambda: 'prices' in served.service.trouble) and set(served.service.book.dark) == {AAPL}
    served.feed.price(served.feed.wanted[AAPL], 201.0)
    time.sleep(2.0)
    assert [each.name for each in served.service.book.active()] == ['x']


def test_every_price_before_the_last_is_told_in_the_past(served, mmr):  # noqa: F811
    """200 and stayed, and 205 within the ten minutes: it had been at 205 for a moment, and "is at 205.01" was said of it at 198 (162)."""
    served.feed.first = {'AAPL': 199.0}
    mmr('add', 'x', '--expires', '1h', '--when', '{"all": [{"price": "AAPL", "above": 200, "for": "2s"}, {"price": "AAPL", "above": 205}], "within": "10m"}')
    listing = served.feed.wanted[AAPL]
    for price in (200.01, 205.01, 201.0):
        served.feed.price(listing, price)
    assert _soon(lambda: served.service.book.active() == [], 10)
    served.feed.price(listing, 198.0)
    what = mmr('wait', '--timeout', '10')['signals'][0]['what']
    assert [each.partition(' USD')[0] for each in what[:2]] == ['AAPL got to 200.01', 'AAPL got to 205.01'] and 'is at' not in ' '.join(what)


def test_one_that_is_there_already_is_said_once(served, mmr):  # noqa: F811
    served.feed.first = {'AAPL': 210.0}
    assert mmr('add', 'x', '--price', 'AAPL above 200 for 5m', '--expires', '1h')['notes'] == [
        'AAPL (NYSE, USD) is at 210, above 200 already: the 300 s begin when it comes back there']


# ── a price that nobody can see for a time ───────────────────────────────────

XYZ_CONID = 1000 + sum(map(ord, 'XYZ'))


def test_a_stream_that_was_lost_holds_up_no_other(served, mmr):  # noqa: F811
    """XYZ had a price, and its stream made room for one of a strategy; AAPL went on (160, a second time)."""
    served.feed.first = {'AAPL': 199.0, 'XYZ': 12.0}
    mmr('add', 'x', '--price', 'AAPL above 200 for 1s', '--price', 'XYZ below 10 for 1s', '--expires', '1h')
    served.feed.renew = lambda: {XYZ_CONID: 'its stream made room'}
    assert _soon(lambda: set(served.service.book.dark) == {XYZ_CONID})
    served.feed.price(served.feed.wanted[AAPL], 201.0)
    assert _soon(lambda: served.service.book.active() == [], 10)
    signal = mmr('wait', '--timeout', '10')['signals'][0]
    assert signal['what'][0].startswith('AAPL got to 201') and 'not_known' not in signal


def test_what_nobody_could_see_is_said_of_the_time_it_was_so(served, mmr):  # noqa: F811
    """The renewals did not get as far as AAPL, its stream ended, and it was asked for again: "no AAPL below 200 from then to" was all that was said (163)."""
    served.feed.first = {'AAPL': 199.0}
    mmr('add', 'x', '--price', 'AAPL above 200 for 1s', '--expires', '1h')
    listing = served.feed.wanted[AAPL]
    served.feed.price(listing, 201.0)
    served.feed.renew = lambda: {AAPL: 'not asked for again'}
    assert _soon(lambda: set(served.service.book.dark) == {AAPL})
    time.sleep(1.5)
    assert [each.name for each in served.service.book.active()] == ['x']     # nothing is said of a time in which nobody can see it
    served.feed.renew = lambda: {}
    assert _soon(lambda: served.service.book.active() == [], 10)
    signal = mmr('wait', '--timeout', '10')['signals'][0]
    assert len(signal['not_known']) == 1 and signal['not_known'][0].startswith('whether the price of AAPL got there between 20')


def test_a_renewal_that_fails_while_the_prices_come_says_nothing(served, mmr):  # noqa: F811
    served.service.TROUBLE_AFTER_S = 5.0
    served.feed.first = {'AAPL': 199.0}
    mmr('add', 'x', '--price', 'AAPL above 200 for 1s', '--expires', '1h')
    listing, served.feed.renew, served.feed.unanswered = served.feed.wanted[AAPL], lambda: {AAPL: 'not asked for again'}, {AAPL}
    until = time.time() + 4.0
    while served.service.book.active() and time.time() < until:
        served.feed.price(listing, 201.0)
        time.sleep(0.02)
    assert served.service.book.active() == [] and 'not_known' not in mmr('wait', '--timeout', '10')['signals'][0]


def test_who_was_not_asked_for_again_is_named():
    from trader.triggers.feed import PriceFeed
    feed = PriceFeed(None, 'tcp://127.0.0.1:1', lambda *a: None)
    asked = []

    def view(contract):
        asked.append(contract)
        if contract == 'refused':
            raise ValueError('no such contract')
        if contract == 'silent':
            raise TimeoutError('5 s')
    feed._view, feed._listens = view, lambda: None
    feed.wanted = {1: 'fine', 2: 'refused', 3: 'silent', 4: 'later', 5: 'last'}
    failed = feed.renew()
    assert asked == ['fine', 'refused', 'silent'] and set(failed) == {2, 3, 4, 5} and 'did not answer' in failed[5] and feed.unanswered == {3, 4, 5}


def test_what_was_so_at_a_crossing_is_not_kept_for_itself(book):  # noqa: F811
    """With an "on H while F" beside it every crossing of G left a line that F was so, and seven hundred of them pushed the hour of F out (161, a second time)."""
    when = {'any': [{'price': 'F', 'above': 10, 'for': '1h'}, {'price': 'G', 'above': 10, 'for': '1h'}, {'on': {'price': 'H', 'above': 100}, 'while': {'price': 'F', 'above': 3}}]}
    _add(book, when=when, expires_s=7200, listings={str(leaf.index): {'conId': {'F': 5, 'G': 6, 'H': 7}[leaf.subject]} for leaf in leaves(parse(when))})
    _price(book, T0 + 1, 9.0)
    _price(book, T0 + 2, 10.5)
    _price(book, T0 + 2, 50.0, 7, 'H')
    for number in range(1, 801):
        assert _price(book, T0 + 3 + number, 9.0 + 2 * (number % 2), 6, 'G') == []
    trigger, = book.active()
    assert len(trigger.happened) == 1 and trigger.dropped == 0 and book.tick(T0 + 3650, T0 + 3650) == ['t']


def test_what_was_told_is_not_kept(book):  # noqa: F811
    """A trigger that repeats told of G four hundred times, and kept all of them (161)."""
    when = {'any': [{'price': 'F', 'above': 10, 'for': '1h'}, {'price': 'G', 'above': 10, 'for': '1s'}]}
    _add(book, when=when, expires_s=7200, repeat=True, cooldown_s=0, listings={'0': {'conId': 5}, '1': {'conId': 5}, '2': {'conId': 6}, '3': {'conId': 6}})
    _price(book, T0 + 1, 9.0)
    _price(book, T0 + 2, 10.5)
    told = 0
    for number in range(1, 401):
        _price(book, T0 + 8 * number, 9.0, 6, 'G')
        _price(book, T0 + 8 * number + 1, 11.0, 6, 'G')
        told += bool(book.tick(T0 + 8 * number + 5, T0 + 8 * number + 5))
    trigger, = book.active()
    assert told == 400 and len(trigger.happened) == 1 == book.db.execute('SELECT COUNT(*) FROM happened').fetchone()[0] and book.tick(T0 + 3650, T0 + 3650) == ['t']


@pytest.mark.parametrize('around, more, fired', [
    ({'then': [{'price': 'F', 'above': 10, 'for': '1m'}, SPY_UNLESS_XYZ], 'within': '3m', 'same_symbol': False}, (), [10]),                   # what came before it
    ({'then': [SPY_UNLESS_XYZ, {'price': 'F', 'above': 20}], 'within': '5m', 'same_symbol': False}, ((4, 'F', 21),), [10]),                    # and after it
    ({'all': [SPY_UNLESS_XYZ, {'price': 'F', 'above': 20}], 'within': '5m', 'same_symbol': False}, ((4, 'F', 21),), [10])])
def test_a_first_price_that_comes_late_finds_all_that_belongs_to_it(book, around, more, fired):  # noqa: F811
    """F stays from 0:30, SPY goes over 550 at 2:00 and again at 6:30, and the first price of XYZ comes at ten minutes (164)."""
    goes = _of(book, around, {'F': 5, 'SPY': 6, 'XYZ': 7})
    assert goes((0, 'F', 9), (0.5, 'F', 10.5), (0, 'SPY', 500), (2, 'SPY', 551), (6, 'SPY', 500), (6.5, 'SPY', 551), (10, 'XYZ', 12), *more) == fired


def test_half_a_second_is_past_as_well():
    found = {'at': T0 + 0.5, 'events': [{'kind': 'price', 'symbol': 'F', 'price': 10.5, 'at': T0}], 'absent': []}
    assert cli._found_in_words(found)[0].startswith('F got to 10.5 at ')
    assert cli._found_in_words({**found, 'at': T0 + 1e-7})[0] == 'F is at 10.5'                                      # that is itself


# ── up to when it is known ───────────────────────────────────────────────────

def _not_known(book, now):
    call = book.take('default', now)[0]
    return [(each['of'], each['from_at'] - T0, each['to_at'] - T0) for signal in call['signals'] for found in signal['found'] for each in found.get('not_known', [])]


def test_a_restart_does_not_make_a_price_seen(tmp_path):
    """The stream was lost, the service was started again, and the alert said that AAPL had not been under 200 (165)."""
    ours = TriggerBook(str(tmp_path / 'x.sqlite'))
    _add(ours, when=STAYS, listings={'0': {'conId': 5}, '1': {'conId': 5}})
    _price(ours, T0 + 1, 9.0)
    _price(ours, T0 + 2, 10.5)
    ours.tick(T0 + 20, T0 + 20)
    ours.unlit(5, T0 + 15)
    for second in range(21, 360):
        assert ours.tick(T0 + second, T0 + second) == []
    ours.close()
    ours = TriggerBook(str(tmp_path / 'x.sqlite'))
    assert ours.tick(T0 + 361, T0 + 361) == [] and ours.dark == {5: T0 + 15}
    ours.lit(5, T0 + 420)
    assert ours.tick(T0 + 421, T0 + 421) == ['t'] and _not_known(ours, T0 + 422) == [('F', 15.0, 302.0)] and ours.dark == {}
    ours.close()


def test_what_was_complete_before_it_got_dark_stays_complete(book):  # noqa: F811
    """F had stayed for its five minutes at 302, its stream made room at 365, and the SPY that was waited for came at 420 (166)."""
    when = {'then': [STAYS, SPY], 'within': '15m', 'same_symbol': False}
    _add(book, when=when, listings={'0': {'conId': 5}, '1': {'conId': 5}, '2': {'conId': 6}})
    _price(book, T0 + 1, 9.0)
    _price(book, T0 + 1, 500.0, 6, 'SPY')
    _price(book, T0 + 2, 10.5)
    for second in range(3, 365):
        book.tick(T0 + second, T0 + second)
    book.unlit(5, T0 + 364)
    assert (_price(book, T0 + 420, 551.0, 6, 'SPY') or book.tick(T0 + 431, T0 + 431)) == ['t'] and _not_known(book, T0 + 440) == []


@pytest.mark.parametrize('answered', [True, False])
def test_a_stream_that_was_refused_was_gone(served, mmr, answered):  # noqa: F811
    """It came back within the ten seconds that a renewal without an answer is given, and the gap was not said (167)."""
    served.service.TROUBLE_AFTER_S = 5.0
    served.feed.first = {'AAPL': 199.0}
    mmr('add', 'x', '--price', 'AAPL above 200 for 1s', '--expires', '1h')
    listing = served.feed.wanted[AAPL]
    served.feed.price(listing, 201.0)
    served.feed.renew, served.feed.unanswered = lambda: {AAPL: 'no room'}, set() if answered else {AAPL}
    assert _soon(lambda: set(served.service.book.dark) == {AAPL})
    time.sleep(1.5)
    served.feed.price(listing, 201.0)
    served.feed.renew = lambda: {}
    assert _soon(lambda: served.service.book.active() == [], 10)
    assert ('not_known' in mmr('wait', '--timeout', '10')['signals'][0]) is answered


@pytest.mark.parametrize('beside', [{'no': {'price': 'G', 'above': 10}, 'for': '1h'}, {'after': {'price': 'H', 'above': 100}, 'unless': {'price': 'G', 'above': 10}, 'within': '1h', 'same_symbol': False}])
def test_what_would_stand_in_the_way_of_nothing_is_not_kept(book, beside):  # noqa: F811
    """At 300 crossings of G what had begun for F was forgotten for them (168)."""
    when, numbers = {'any': [{'price': 'F', 'above': 10, 'for': '1h'}, beside]}, {'F': 5, 'G': 6, 'H': 7}
    _add(book, when=when, expires_s=7200, listings={str(leaf.index): {'conId': numbers[leaf.subject]} for leaf in leaves(parse(when)) if leaf.kind == 'price'})
    _price(book, T0 + 1, 9.0)
    _price(book, T0 + 1, 90.0, 7, 'H')
    _price(book, T0 + 2, 10.5)
    for number in range(1, 1701):
        assert _price(book, T0 + 2 + 2 * number, 9.0 + 2 * (number % 2), 6, 'G') == [] == book.tick(T0 + 3 + 2 * number, T0 + 3 + 2 * number)
    assert book.active()[0].dropped == 0 and book.tick(T0 + 3650, T0 + 3650) == ['t']


@pytest.mark.parametrize('crossed', [280, 305])
def test_a_silence_that_begins_again_later_is_ended_by_what_came_long_ago(book, crossed):  # noqa: F811
    """"No signal and no F above 10 for a minute", while the log of signals was behind for all of 13 minutes and F crossed 305 times: the crossings had been thrown
    away when the silences were judged, and eleven were told that there had not been (169)."""
    _add(book, when={'no': {'any': [{'signal': 'any'}, {'price': 'F', 'above': 10}]}, 'for': '1m'}, repeat=True, cooldown_s=0, when_busy='queue:500', listings={'2': {'conId': 5}})
    _price(book, T0 + 1, 9.0)
    crossings = {round(130 + 2 * number, 1) for number in range(crossed)}
    for second in range(2, 810):
        if second in crossings:
            _price(book, T0 + second, 11.0)
            _price(book, T0 + second + 0.5, 9.0)
        book.tick(T0 + second + 0.75, {'price': T0 + second + 0.75, 'signal': T0 + (second + 0.75 if second >= 780 else 1)})
    told = [each['at'] - T0 for (events,) in book.db.execute('SELECT events FROM inbox').fetchall() for each in json.loads(events)]
    last = 130 + 2 * (crossed - 1) + 60
    assert told == [60, 120, last] or crossed > 300 and set(told) <= {60, 120, last} and book.active()[0].dropped > 0       # more is not kept than there is room for, and that is said


_PATH = st.lists(st.sampled_from([99, 100, 101]), min_size=80, max_size=80)
_OUT = st.lists(st.tuples(st.integers(1, 75), st.integers(1, 30)), max_size=3)


@settings(max_examples=300, deadline=None)
@given(_PATH, _PATH, st.lists(st.integers(1, 6), min_size=80, max_size=80), _OUT, st.integers(3, 12), st.lists(st.integers(1, 79), max_size=2))
def test_what_is_told_is_true_or_says_what_nobody_saw(one, other, pace, outages, long, restarts):
    """F and G go over 100 and back, second by second; F cannot be seen at times, and the service is started again at times. What is told without
    ``not_known`` was so, and all that was so and could be seen is told."""
    paths = {'F': [one[sum(pace[:n + 1]) % 80] for n in range(80)], 'G': [other[(n // 5) % 80] for n in range(80)]}
    numbers, dark = {'F': 5, 'G': 6}, {second for begins, lasts in outages for second in range(begins, begins + lasts)}
    when = {'any': [{'price': name, 'above': 100, 'for': long} for name in 'FG']}
    with tempfile.TemporaryDirectory() as directory:
        path = str(Path(directory) / 'x.sqlite')
        ours = TriggerBook(path)
        _add(ours, when=when, repeat=True, cooldown_s=0, when_busy='queue:500', listings={str(leaf.index): {'conId': numbers[leaf.subject]} for leaf in leaves(parse(when))})
        for second in range(80):
            if second in restarts:
                ours.close()
                ours = TriggerBook(path)
            if second in dark and 5 not in ours.dark:
                ours.unlit(5, T0 + second - 0.5)
            if second not in dark and 5 in ours.dark:
                ours.lit(5, T0 + second)
            for name in 'FG':
                if name == 'G' or second not in dark:
                    _price(ours, T0 + second, float(paths[name][second]), numbers[name], name)
            ours.tick(T0 + second + 0.25, T0 + second + 0.25)
        if 5 in ours.dark:
            ours.lit(5, T0 + 80)
        for second in range(80, 100):
            ours.tick(T0 + second + 0.25, T0 + second + 0.25)
        told = [(event['symbol'], round(event['at'] - T0), 'not_known' in found) for (events,) in ours.db.execute('SELECT events FROM inbox').fetchall() for found in json.loads(events) for event in found['events']]
        ours.close()

    def stays(name, begins):
        """What nobody saw after the last second is not known to be otherwise."""
        return all(price >= 100 for price in paths[name][begins:begins + long + 1])
    for name, begins, unknown in told:
        assert stays(name, begins) or unknown and name == 'F', (name, begins)
    for name in 'FG':
        for begins in range(1, 80 - long):
            seen = name == 'G' or dark.isdisjoint(range(begins - 1, begins + long + 1))
            if seen and paths[name][begins - 1] < 100 <= paths[name][begins] and stays(name, begins):
                assert (name, begins, False) in told, (name, begins, told)
