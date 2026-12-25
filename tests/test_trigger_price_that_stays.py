"""``{"price": "BTC", "above": 49900, "for": "5m"}``: the price gets there and is not under it again for five minutes.

An LLM wrote it so on 2026-12-25 and was told that "for" is not understood beside "price"; the help had no word of how to
say it. Said with "after" and "unless" at one level it had a hole: at 200 a price is above 200 and below it, so one that
only touched it and fell back never went below, and had "stayed".
"""

import itertools

import pytest

from test_trigger_book import _add, _price, book, T0  # noqa: F401 - the fixture
from trader.triggers import cli, conditions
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
    from trader.triggers.book import TriggerBook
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
