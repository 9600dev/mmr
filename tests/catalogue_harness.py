"""The stack a symbol is resolved through, with nothing replaced but IB.

What a test gets from here is the production path from the text an operator
types to the contract that would be sent:

    mmr_cli.build_parser() / dispatch()            real
    trader.sdk.MMR                                 real
    the RPC wire (msgpack + the restricted dill)   real codec, no socket
    TraderServiceApi.resolve_symbol / _contract    real
    Trader.resolve_symbol / resolve_contract       real
    UniverseAccessor on a DuckDB file              real, one file per test
    IB (reqContractDetailsAsync)                   SCRIPTED: a function Contract -> [ContractDetails]

The decisions under test (which stored row answers, which listing is chosen,
what is asked of IB, what a writer stores) are never stubbed. Orders and
quotes stop at the RPC boundary: ``place_order_simple`` and ``get_snapshot``
record the contract they were handed, because which contract arrives there IS
the answer to "what does this symbol mean".

One exception, named where it is used: a property that draws a whole catalogue
per example keeps it in a ``MemoryStore`` instead of a DuckDB file. What the
accessor and the handlers decide is still production's; the example tests
beside such a property read and write a file.

Not a test module (no ``test_`` prefix): imported by the catalogue / resolver
test files in ``tests/`` and ``tests/invariants/``.
"""
from __future__ import annotations

import asyncio
import contextlib
import copy
import json
import logging
import os
from types import SimpleNamespace
from typing import Callable, Iterable, List, Optional

from hypothesis import strategies as st
from ib_async import Contract, ContractDetails

from trader.common.ib_compat import new_ticker
from trader.common.reactivex import SuccessFail
from trader.data.data_access import SecurityDefinition
from trader.data.universe import Universe, UniverseAccessor
from trader.messaging.clientserver import pack, unpack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading.trading_runtime import Trader

LIBRARY = 'Universes'


# ---------------------------------------------------------------------------
# Instruments. Deliberately not unit: two listings under one ticker in two
# currencies, two under one ticker in ONE currency, a ticker that is a number,
# a number that is a conId, an option with a multiplier, a future, two forex
# pairs with one base currency.
# ---------------------------------------------------------------------------

def details(con_id, symbol, exchange, primary, currency, sec_type='STK', valid='',
            multiplier='', long_name='') -> ContractDetails:
    """One row of IB's answer to reqContractDetails."""
    return ContractDetails(
        contract=Contract(conId=con_id, symbol=symbol, secType=sec_type, exchange=exchange,
                          primaryExchange=primary, currency=currency, multiplier=multiplier),
        validExchanges=valid, longName=long_name)


def definition(con_id, symbol, exchange, primary, currency, sec_type='STK', valid='',
               multiplier='', long_name='') -> SecurityDefinition:
    """The catalogue row production builds from that answer."""
    return SecurityDefinition.from_contract_details(
        details(con_id, symbol, exchange, primary, currency, sec_type=sec_type, valid=valid,
                multiplier=multiplier, long_name=long_name))


BHP_ASX = dict(con_id=4036812, symbol='BHP', exchange='ASX', primary='ASX', currency='AUD', valid='ASX,SMART')
BHP_ADR = dict(con_id=4721, symbol='BHP', exchange='NYSE', primary='NYSE', currency='USD', valid='SMART,NYSE')
# One ticker, one currency, two instruments (STMicroelectronics in Paris and in Milan).
STM_PARIS = dict(con_id=1001, symbol='STM', exchange='SBF', primary='SBF', currency='EUR', valid='SBF,SMART')
STM_MILAN = dict(con_id=1002, symbol='STM', exchange='BVME', primary='BVME', currency='EUR', valid='BVME,SMART')
# One ticker, one currency AND one listing venue, two instruments (a second line of the Paris
# share): nothing but the conId tells them apart, and no exchange or currency hint can.
STM_PARIS_LINE_2 = dict(con_id=1003, symbol='STM', exchange='SBF', primary='SBF', currency='EUR', valid='SBF,SMART')
# conId 4391 is AMD; the TICKER 4391 is a Tokyo listing (the 2026-11 incident).
AMD = dict(con_id=4391, symbol='AMD', exchange='SMART', primary='NASDAQ', currency='USD', valid='SMART,NASDAQ')
TOKYO_4391 = dict(con_id=128221987, symbol='4391', exchange='TSEJ', primary='TSEJ', currency='JPY',
                  valid='TSEJ,SMART')
AAPL_PUT = dict(con_id=700010, symbol='AAPL', exchange='SMART', primary='', currency='USD', sec_type='OPT',
                multiplier='100')
ES_DEC = dict(con_id=495512563, symbol='ES', exchange='CME', primary='', currency='USD', sec_type='FUT',
              multiplier='50')
# The same future, two more contract months: one symbol, exchange, currency and multiplier.
ES_MAR = dict(ES_DEC, con_id=533620665)
ES_JUN = dict(ES_DEC, con_id=551601561)
EURUSD = dict(con_id=12087792, symbol='EUR', exchange='IDEALPRO', primary='', currency='USD', sec_type='CASH')
EURGBP = dict(con_id=12087807, symbol='EUR', exchange='IDEALPRO', primary='', currency='GBP', sec_type='CASH')

AUDJPY = dict(con_id=14433412, symbol='AUD', exchange='IDEALPRO', primary='', currency='JPY', sec_type='CASH')

IDEALPRO_PAIRS = {('EUR', 'USD'): 12087792, ('EUR', 'GBP'): 12087807, ('USD', 'JPY'): 15016059,
                  ('GBP', 'JPY'): 14321016, ('AUD', 'USD'): 14433401, ('GBP', 'USD'): 12087797,
                  ('AUD', 'JPY'): 14433412}


def idealpro(contract: Contract) -> List[ContractDetails]:
    """IDEALPRO as IB answers it: a definition for exactly the pair asked for, nothing else.
    A question that names no exchange is answered too (IB reads an unset exchange as any);
    one that names another exchange, another security type or no such pair gets nothing."""
    con_id = IDEALPRO_PAIRS.get((contract.symbol, contract.currency))
    if contract.secType != 'CASH' or contract.exchange not in ('', 'IDEALPRO') or con_id is None:
        return []
    return [details(con_id, contract.symbol, 'IDEALPRO', '', contract.currency, sec_type='CASH')]


def listings(*rows: dict) -> Callable[[Contract], List[ContractDetails]]:
    """IB for a set of listings: every row satisfying whatever the question states.

    An unset field of the question is "any", as reqContractDetails reads it; a
    conId question is answered with that conId only.
    """
    def answer(contract: Contract) -> List[ContractDetails]:
        out = []
        for row in rows:
            if contract.conId and contract.conId != row['con_id']:
                continue
            if contract.symbol and contract.symbol != row['symbol']:
                continue
            if contract.secType and contract.secType != row.get('sec_type', 'STK'):
                continue
            if contract.currency and contract.currency != row['currency']:
                continue
            if contract.exchange and contract.exchange not in (row['exchange'], row['primary'], 'SMART'):
                continue
            out.append(details(**row))
        return out
    return answer


# ---------------------------------------------------------------------------
# Near misses. Tickers, venues, security types and conIds that are PARTS of one
# another, so that a lookup comparing anything but whole values answers one
# with another's row. They are IB's spellings: A, AA, AAP and AAPL are four US
# listings, and PL, BH, BHP and HP four more; BRK A and BRK B are two share
# classes; 1, 11, 113, 1113 and 13 are Hong Kong tickers and 4391 a Tokyo one
# (439 is just its beginning); TSE is Toronto and TSEJ Tokyo; SEHKNTL, IBIS2,
# ASXCEN and ARCAEDGE are venues beside SEHK, IBIS, ASX and ARCA; the security
# types IOPT and CONTFUT end in OPT and FUT. The conIds begin with one another
# as text, and three of them are also the number a ticker above spells.
#
# Three shapes are in the ticker pool on purpose, and a test pins that they
# stay (tests/test_catalogue_row_identity.py, "the near pool holds ..."):
#   - a ticker of two words whose FIRST WORD is no ticker of the pool: `BRK`
#     beside BRK A / BRK B says nothing about which class is meant;
#   - one whose first word IS another instrument: JPM PRC is a preferred share
#     of the company whose common stock is JPM;
#   - a proper prefix of FOUR or more characters: GOOG is a listing of its own
#     and four of GOOGL's five characters (a warrant or a unit beside its
#     common stock has the same shape), and JPM P / JPM PR are five and six
#     characters of JPM PRC and no ticker at all.
# Without them the longest proper prefix any test could ask was three
# characters, and a lookup that reads a text of four or more characters as
# "starts with", or a first word as the ticker, passed everything.
# ---------------------------------------------------------------------------

NEAR_TICKERS = ('A', 'AA', 'AAP', 'AAPL', 'PL', 'BH', 'BHP', 'HP', 'BRK A', 'BRK B',
                '1', '11', '113', '1113', '13', '439', '4391', 'GOOG', 'GOOGL', 'JPM', 'JPM PRC')
NEAR_VENUES = ('TSE', 'TSEJ', 'SEHK', 'SEHKNTL', 'IBIS', 'IBIS2', 'ASX', 'ASXCEN', 'ARCA', 'ARCAEDGE', 'SMART')
NEAR_TYPES = ('STK', 'OPT', 'IOPT', 'FUT', 'CONTFUT')
NEAR_CONIDS = (439, 4391, 43910, 1113, 11130, 403681, 4036812, 12822198, 128221987)


def near_parts(text: str) -> List[str]:
    """Every proper part of ``text``: a prefix, a suffix, an inner piece. Never empty, and
    never with space at either end - a padded spelling of a text is not another text."""
    parts = {text[start:stop] for start in range(len(text)) for stop in range(start + 1, len(text) + 1)}
    return sorted(part for part in parts - {text} if part == part.strip())


def near_changes(text: str) -> List[str]:
    """``text`` one keystroke away: one more character (at either end or inside), one character
    changed, two neighbours swapped, one dropped from inside. `J` turns TSE into TSEJ, `2` IBIS
    into IBIS2, `1` the ticker 1 into 11. Never ``text`` itself, a padded spelling of it, or
    ``text`` with only a space dropped."""
    size = len(text)
    changed = {text[:at] + extra + text[at:] for at in range(size + 1) for extra in 'AJX12'}
    changed |= {text[:at] + extra + text[at + 1:] for at in range(size) for extra in 'AJX12'}
    changed |= {text[:at] + text[at + 1] + text[at] + text[at + 2:] for at in range(size - 1)}
    changed |= {text[:at] + text[at + 1:] for at in range(1, size - 1)}
    squeezed = text.replace(' ', '')
    return sorted(candidate for candidate in changed - {text}
                  if candidate == candidate.strip() and candidate.replace(' ', '') != squeezed)


def near_texts(text: str) -> List[str]:
    """Everything near ``text`` and not ``text``: its proper parts and its one-keystroke
    changes - what a whole-value comparison has to tell apart from ``text``."""
    return sorted(set(near_parts(text)) | set(near_changes(text)))


def as_numbers(texts: Iterable[str]) -> List[int]:
    """The texts that spell a positive number as IB writes a conId (digits, no leading zero),
    as ints: ``as_numbers(near_parts('4391'))`` are the conIds whose digits are part of 4391's."""
    return sorted({int(text) for text in texts if text.isdigit() and not text.startswith('0')})


def proper_prefixes(text: str, at_least: int = 1) -> List[str]:
    """The proper prefixes of ``text`` that have ``at_least`` that many characters, shortest
    first - some of its ``near_parts``, so none with space at its end: `GOOG` of GOOGL from
    four characters on, `JPM P` and `JPM PR` of JPM PRC from five."""
    return [text[:size] for size in range(at_least, len(text)) if text[:size] == text[:size].strip()]


def proper_suffixes(text: str, at_least: int = 1) -> List[str]:
    """The proper suffixes of ``text`` that have ``at_least`` that many characters, shortest first, none
    with space at its beginning: `OOGL` of GOOGL from four characters on, `PRC` and `PM PRC` of JPM PRC."""
    return [text[-size:] for size in range(at_least, len(text)) if text[-size:] == text[-size:].strip()]


def first_word(text: str) -> Optional[str]:
    """The first word of a ticker of several words (`BRK` of BRK B, `JPM` of JPM PRC); None for
    a ticker of one word."""
    return text.split(' ')[0] if ' ' in text else None


def every_part(name) -> list:
    """Every proper part of a ticker, as texts, or of a conId, as ints."""
    return near_parts(name) if type(name) is str else as_numbers(near_parts(str(name)))


# Which near miss a generated question is, is a draw - and one draw among a ticker's parts asked
# for the first word of `BRK B` in fewer than half the runs. So besides its drawn questions a
# generated property asks EVERY proper part of every name it stores (the shape EVERY_PART), and
# reports as Hypothesis events the two kinds of part a lookup can get wrong at any length:
EVERY_PART = 'every proper part of a stored ticker or conId'
FIRST_WORD = 'the first word of a stored ticker of two words, itself not stored'
LONG_PREFIX = 'four or more characters that a stored ticker starts with, themselves not stored'


def kinds_of_part(text: str, tickers: Iterable[str]) -> List[str]:
    """Which of the two counted kinds ``text`` is among the ``tickers`` stored: FIRST_WORD
    (`BRK` beside BRK B), LONG_PREFIX (`GOOG` beside GOOGL, `JPM P` beside JPM PRC), both or
    neither - and neither when the text is itself one of the tickers stored: a whole ticker
    is not a part of another."""
    tickers = set(tickers)
    if text in tickers:
        return []
    return ([FIRST_WORD] if any(first_word(ticker) == text for ticker in tickers) else []) + (
        [LONG_PREFIX] if any(text in proper_prefixes(ticker, at_least=4) for ticker in tickers) else [])


def near_pool() -> List[dict]:
    """The WHOLE ticker pool as stocks - one instrument per ticker of ``NEAR_TICKERS``, as row
    specs - for sweeps that draw nothing: every text near every ticker of the pool, the same
    in every run, so that what such a sweep catches does not depend on a draw.

    The first nine rows carry the conIds of ``NEAR_CONIDS``: three numbers that are tickers
    of the pool (439, 4391, 1113) are the conIds of OTHER rows of it, and those conIds begin
    with one another. The listings are of four kinds (two US venues behind SMART, Hong Kong
    direct, Tokyo)."""
    venues = (dict(exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE'),
              dict(exchange='SMART', primary='NASDAQ', currency='USD', valid='SMART,NASDAQ'),
              dict(exchange='SEHK', primary='SEHK', currency='HKD', valid='SEHK'),
              dict(exchange='TSEJ', primary='TSEJ', currency='JPY', valid='TSEJ,SMART'))
    con_ids = NEAR_CONIDS + tuple(53000017 + 7919 * index for index in range(len(NEAR_TICKERS) - len(NEAR_CONIDS)))
    return [dict(con_id=con_id, symbol=symbol, **venues[index % len(venues)])
            for index, (con_id, symbol) in enumerate(zip(con_ids, NEAR_TICKERS))]


# ---------------------------------------------------------------------------
# Tickers with a DOT. IB writes a London ticker of fewer than three letters with
# a dot after it, and a class share in London or Toronto with the class after
# one: `BA.` is BAE Systems, `BT.A` BT Group, `RCI.B` the class B share of
# Rogers Communications. The text BEFORE the dot is another instrument or none:
# `BA` is Boeing, `RCI` is Rogers' New York listing, `BT` is nothing here. It is
# the first word of `BRK B` over again, with a dot where the space is.
#
# None of them is in the near pools above, on purpose. A bare text with a dot
# is read as `TICKER.EXCHANGE` - and one that ends in a dot is answered with the
# ticker without it, the defect NEW-WP-27-1 names - so the generated properties,
# which ask every name bare, would state that defect as the rule. The dotted
# tickers have examples and sweeps of their own, which ask a dotted ticker with
# its exchange stated (that switches the `TICKER.EXCHANGE` reading off) and
# only its dot-free parts bare. Boeing's conId is IB's; the others are
# illustrative.
# ---------------------------------------------------------------------------

BOEING = dict(con_id=4762, symbol='BA', exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE')
BAE_SYSTEMS = dict(con_id=29609134, symbol='BA.', exchange='LSE', primary='LSE', currency='GBP', valid='LSE,SMART')
BT_GROUP = dict(con_id=46681391, symbol='BT.A', exchange='LSE', primary='LSE', currency='GBP', valid='LSE,SMART')
ROGERS_B = dict(con_id=7001, symbol='RCI.B', exchange='SMART', primary='TSE', currency='CAD', valid='SMART,TSE')
ROGERS_NYSE = dict(con_id=11017, symbol='RCI', exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE')
DOTTED = (BAE_SYSTEMS, BT_GROUP, ROGERS_B)        # a dot at the end, and a dot inside (routed directly, and via SMART)


def before_the_dot(text: str) -> Optional[str]:
    """The text before the first dot of a ticker that has one (`BA` of BA., `BT` of BT.A, `RCI` of
    RCI.B); None for a ticker without a dot."""
    return text.split('.')[0] if '.' in text else None


def after_the_dot(text: str) -> Optional[str]:
    """The text after the last dot of a ticker that has one inside (`A` of BT.A, `B` of RCI.B); None for
    a ticker without a dot or with nothing after it (BA.)."""
    return text.rsplit('.', 1)[1] or None if '.' in text else None


def venues_of(spec: dict) -> List[str]:
    """The exchanges a row answers on: its route and its listing venue (one entry where they are the
    same, or where IB names no listing venue)."""
    return list(dict.fromkeys(venue for venue in (spec['exchange'], spec['primary']) if venue))


# ---------------------------------------------------------------------------
# LONGER tickers with a dot. `BA.`, `BT.A` and `RCI.B` have two or three letters
# before the dot, at most ONE character after it, and one dot - and for a while
# no dotted ticker anything here stored, held or generated was larger on any
# count than four letters, two characters and one dot. A lookup that reads the
# text before the dot as the ticker only when that text has five or more
# characters, only when three or more follow the dot, or only for a ticker with
# two dots, passed everything then.
#
# Class and preferred shares elsewhere are longer on each count. As IB is
# believed to write them - from memory, not checked against IB here, and the
# rule does not depend on it: `MAERSK.B`, a class share in Copenhagen, has SIX
# characters before its dot; `ALIV.SDB`, a Swedish depositary receipt, THREE
# after it; and Toronto's preferred shares have TWO dots: `BCE.PR.A` is a
# preferred share of the company whose New York listing is `BCE`. The text
# before the first dot is another instrument or none, as before; and of a
# ticker with two dots so is the text before the LAST one (`BCE.PR`). The
# conIds and the venue codes are illustrative.
# ---------------------------------------------------------------------------

MAERSK_B = dict(con_id=3152342, symbol='MAERSK.B', exchange='CSE', primary='CSE', currency='DKK', valid='CSE,SMART')
ALIV_SDB = dict(con_id=3691937, symbol='ALIV.SDB', exchange='SFB', primary='SFB', currency='SEK', valid='SFB,SMART')
BCE_PR_A = dict(con_id=42354512, symbol='BCE.PR.A', exchange='SMART', primary='TSE', currency='CAD',
                valid='SMART,TSE')
BCE = dict(con_id=4458782, symbol='BCE', exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE')
LONGER_DOTTED = (MAERSK_B, ALIV_SDB, BCE_PR_A)    # six characters before the dot; three after it; two dots


def stems(text: str) -> List[str]:
    """The beginnings of a ticker that end just before one of its dots, shortest first: `BCE` and `BCE.PR` of
    BCE.PR.A, `BA` of BA., nothing of a ticker without a dot. The first is ``before_the_dot``."""
    return [text[:at] for at, character in enumerate(text) if character == '.' and at]


def before_the_last_dot(text: str) -> Optional[str]:
    """The text before the LAST dot of a ticker that has two dots or more (`BCE.PR` of BCE.PR.A); None for a
    ticker with one dot or none - there it is ``before_the_dot``."""
    return text.rsplit('.', 1)[0] if text.count('.') >= 2 else None


def dot_pieces(text: str) -> List[str]:
    """What its dots cut a ticker into - every text a lookup that gives a dot a meaning could take for the
    ticker: for each dot the text before it and the text after it, and each piece between two dots. `BCE`,
    `BCE.PR`, `PR`, `PR.A` and `A` of BCE.PR.A; `BT` and `A` of BT.A; `BA` of BA.; nothing of a ticker without a
    dot. Each is a proper part of the ticker and none is empty."""
    pieces = set(text.split('.')) if '.' in text else set()
    for at, character in enumerate(text):
        if character == '.':
            pieces |= {text[:at], text[at + 1:]}
    return sorted(pieces - {'', text})


# Tickers with a dot of EVERY size up to sixteen characters. Nothing in a lookup knows how many characters a
# ticker has before its dot, how many after it, or how many dots it has. ``DOTTED_SIZES`` are the sizes of the
# pieces between the dots, cut from sixteen different characters (``LONG_WORD``, below):
#   - a root of EVERY length from one character to fourteen, a dot, and one character more (`A.B`, `AB.C`, ...);
#   - a root of fifteen characters and a dot at its end, which makes sixteen;
#   - two characters, a dot, and a class of EVERY length from none (`AB.`) to thirteen characters; one character,
#     a dot and fourteen more;
#   - BOTH long - five or more characters before the dot and three or more after it - four ways, three of them
#     of sixteen characters in all;
#   - two dots, six ways: the shape of `BCE.PR.A`; one character in each piece; a dot at the end (`ABC.DE.`); a
#     root of five characters; and two of sixteen characters in all, one of them with a root of ten;
#   - three dots, in ten characters and in sixteen.
# They are constructed and claim no listing. ``MAX_TICKER`` (sixteen characters) and three dots are as far as
# "the text before a dot is not the ticker" is SHOWN for a ticker with a dot; a lookup that changes its mind
# only for a longer ticker, or for one with four dots, is not told apart.
DOTTED_SIZES = tuple(dict.fromkeys(
    [(root, 1) for root in range(1, 15)] + [(15, 0)]
    + [(2, after) for after in range(0, 14)] + [(1, 14)]
    + [(5, 3), (8, 7), (12, 3), (5, 10)]
    + [(3, 2, 1), (1, 1, 1), (3, 2, 0), (5, 3, 2), (10, 1, 3), (6, 4, 4)]
    + [(3, 2, 1, 1), (4, 4, 3, 2)]))


def dotted_cut(text: str, *sizes: int) -> str:
    """``text`` cut into consecutive pieces of the ``sizes`` given, with a dot between two pieces:
    ``dotted_cut('ABCDEF', 3, 2, 1)`` is `ABC.DE.F`. A last size of 0 is a dot at the end (`ABC.`)."""
    pieces, at = [], 0
    for size in sizes:
        pieces.append(text[at:at + size])
        at += size
    return '.'.join(pieces)


# Any OTHER mark. A space and a dot are the two marks in the stock tickers above; other sources write a
# class share with a hyphen or a slash (`BF-B`, `BF/B` for IB's `BF B`). Nothing in a lookup may give
# such a mark a meaning: the text before it is not the ticker, whichever mark it is. These tickers are
# constructed - a class-share shape and a trailing-mark shape for each of five marks - and claim no
# listing.
MARKS = '-&/+_'
MARKED_TICKERS = tuple(shape.format(mark) for mark in MARKS for shape in ('BF{}B', 'BF{}'))


def marked_pool() -> List[dict]:
    """``MARKED_TICKERS`` as stocks, one instrument per ticker, as row specs (conIds illustrative)."""
    return [dict(con_id=59000041 + 6271 * index, symbol=symbol, exchange='SMART', primary='NYSE', currency='USD',
                 valid='SMART,NYSE') for index, symbol in enumerate(MARKED_TICKERS)]


@st.composite
def dotted_tickers(draw):
    """Hypothesis strategy: SEVEN tickers with a dot, of seven shapes, and every shape comes with every draw -
    so which shape is asked is not a draw:

        ROOT.               a root of one to four letters and a dot                       `BP.`
        ROOT.CLASS          that root and a class of one or two letters or digits         `BP.A`, `TECK.B`
        LONGROOT.           a root of FIVE to thirteen letters and a dot                  `MAERSK.`
        LONGROOT.CLASS      that root and a class of one or two                           `MAERSK.B`
        ROOT.LONGCLASS      the short root and THREE to eleven characters after the dot   `ALIV.SDB`
        LONGROOT.LONGCLASS  both long: five to eight letters, three to seven characters   `ABCDE.FGH`
        ROOT.MID.CLASS      TWO dots: the short root, one to three characters, a class    `BCE.PR.A`

    The first two are the shapes of `BA.` and `BT.A`, and were once all this strategy drew. None is longer
    than ``MAX_TICKER``, sixteen characters. How MANY characters a long root or a long class has is a draw;
    that every length is asked is the statement of the sweeps over ``DOTTED_TICKERS``."""
    letters = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ'
    root = draw(st.text(alphabet=letters, min_size=1, max_size=4))
    share_class = draw(st.text(alphabet=letters + '0123456789', min_size=1, max_size=2))
    characters = letters + '0123456789'
    long_root = draw(st.text(alphabet=letters, min_size=5, max_size=13))
    long_class = draw(st.text(alphabet=characters, min_size=3, max_size=11))
    middle = draw(st.text(alphabet=characters, min_size=1, max_size=3))
    last = draw(st.text(alphabet=characters, min_size=1, max_size=2))
    return (root + '.', root + '.' + share_class,
            long_root + '.', long_root + '.' + share_class,
            root + '.' + long_class,
            long_root[:8] + '.' + long_class[:7],
            root + '.' + middle + '.' + last)


# What a property that draws ``dotted_tickers`` counts, to show that each new shape was asked in EVERY example.
LONG_ROOT = 'five or more characters before the dot of a stored ticker'
LONG_CLASS = 'the text before the dot of a stored ticker that has three or more characters after it'
BEFORE_FIRST_OF_TWO = 'the text before the first dot of a stored ticker with two dots'
BEFORE_LAST_OF_TWO = 'the text before the last dot of a stored ticker with two dots'
# ... and how many of each ONE draw gives it to ask: three long roots (alone, with a class, with a long class),
# two long classes (after the short root, after a long one), and the one ticker with two dots.
KINDS_IN_EVERY_DRAW = {LONG_ROOT: 3, LONG_CLASS: 2, BEFORE_FIRST_OF_TWO: 1, BEFORE_LAST_OF_TWO: 1}


def kinds_of_dotted_part(part: str, ticker: str) -> List[str]:
    """Which of the four counted kinds the ``part`` of a ``ticker`` with a dot is: `MAERSK` of MAERSK.B is
    LONG_ROOT, `ALIV` of ALIV.SDB is LONG_CLASS, `BCE` of BCE.PR.A is BEFORE_FIRST_OF_TWO and `BCE.PR`
    BEFORE_LAST_OF_TWO; `BA` of BA. and `RCI` of RCI.B are none of them."""
    kinds = []
    if part == before_the_dot(ticker):
        kinds += [LONG_ROOT] if len(part) >= 5 else []
        kinds += [LONG_CLASS] if len(ticker) - len(part) - 1 >= 3 and ticker.count('.') == 1 else []
        kinds += [BEFORE_FIRST_OF_TWO] if ticker.count('.') == 2 else []
    if part == before_the_last_dot(ticker) and ticker.count('.') == 2:
        kinds.append(BEFORE_LAST_OF_TWO)
    return kinds


# ---------------------------------------------------------------------------
# LONG tickers. No ticker of ``NEAR_TICKERS`` is longer than `JPM PRC`, seven
# characters, so the longest proper part the near pools can ask has six - and a
# lookup that reads a text of seven or more characters as "starts with" passed
# everything. IB's tickers do get longer (`SCHW PRD`, a preferred share of a
# four-letter company, has eight), and nothing in a lookup knows how long one
# may be. So: tickers of EVERY length from eight to sixteen characters - one
# word of that length, cut from sixteen different characters, and tickers of
# several words, cut from `SCHW PRD WI RT A` wherever a cut does not end in a
# space. Only `SCHW PRD` is claimed to be an IB spelling; the others are
# constructed - more words in the same manner - and claim no listing. Each cut
# is a prefix of the longer ones, so stored together they are also tickers that
# start alike over eight to fifteen characters.
#
# ``MAX_TICKER`` is the length up to which "however long a part is, it is not
# the ticker" is SHOWN, here and by ``sixteen_characters``; a lookup that
# changes its mind only from seventeen characters on is not told apart.
# ---------------------------------------------------------------------------

MAX_TICKER = 16
LONG_WORD = 'ABCDEFGHJKLMNPQR'
LONG_WORDS = 'SCHW PRD WI RT A'
TICKER_CHARACTERS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789'


def cuts(text: str, at_least: int = 1) -> List[str]:
    """Every prefix of ``text`` of ``at_least`` that many characters or more, and ``text`` itself, that
    does not end in a space: the tickers of every length one text gives."""
    return [text[:size] for size in range(at_least, len(text) + 1) if text[:size] == text[:size].strip()]


LONG_TICKERS = tuple(cuts(LONG_WORD, at_least=8) + cuts(LONG_WORDS, at_least=8))
# The largest conId a signed 32-bit integer holds: ten digits, one more than any conId of the near pool.
LONGEST_CONID = 2147483647


def long_pool() -> List[dict]:
    """``LONG_TICKERS`` as stocks, one instrument per ticker, as row specs - for sweeps that draw nothing.
    The listings are of the four kinds ``near_pool`` uses; every conId is different, the first is the
    ten-digit ``LONGEST_CONID`` and the others have nine digits."""
    venues = (dict(exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE'),
              dict(exchange='SMART', primary='NASDAQ', currency='USD', valid='SMART,NASDAQ'),
              dict(exchange='SEHK', primary='SEHK', currency='HKD', valid='SEHK'),
              dict(exchange='TSEJ', primary='TSEJ', currency='JPY', valid='TSEJ,SMART'))
    con_ids = (LONGEST_CONID,) + tuple(418893644 + 104729 * index for index in range(1, len(LONG_TICKERS)))
    return [dict(con_id=con_id, symbol=symbol, **venues[index % len(venues)])
            for index, (con_id, symbol) in enumerate(zip(con_ids, LONG_TICKERS))]


DOTTED_TICKERS = tuple(dotted_cut(LONG_WORD, *sizes) for sizes in DOTTED_SIZES)


def dotted_pool() -> List[dict]:
    """``DOTTED_TICKERS`` as stocks, one instrument per ticker, as row specs - for sweeps that draw nothing. The
    listings are of four kinds - routed directly in London; routed through SMART and listed in Toronto, and in
    New York; routed in Hong Kong with no listing venue - and every conId is different (and illustrative)."""
    venues = (dict(exchange='LSE', primary='LSE', currency='GBP', valid='LSE,SMART'),
              dict(exchange='SMART', primary='TSE', currency='CAD', valid='SMART,TSE'),
              dict(exchange='SMART', primary='NYSE', currency='USD', valid='SMART,NYSE'),
              dict(exchange='SEHK', primary='', currency='HKD', valid='SEHK'))
    return [dict(con_id=63000019 + 7919 * index, symbol=symbol, **venues[index % len(venues)])
            for index, symbol in enumerate(DOTTED_TICKERS)]


@st.composite
def sixteen_characters(draw):
    """Hypothesis strategy: a text of exactly ``MAX_TICKER`` characters written as IB writes a ticker -
    upper-case letters and digits in one to four words, one space between two words and none at either
    end. ``cuts`` of it are tickers of every length up to sixteen, so a property that stores each cut in
    turn covers every length in every example: how long a generated ticker is, is not a draw."""
    characters = draw(st.lists(st.sampled_from(TICKER_CHARACTERS), min_size=MAX_TICKER, max_size=MAX_TICKER))
    spaces = sorted(draw(st.lists(st.integers(1, MAX_TICKER - 2), max_size=3, unique=True)))
    for index, at in enumerate(spaces):
        if index == 0 or at - spaces[index - 1] > 1:               # never two spaces in a row
            characters[at] = ' '
    return ''.join(characters)


@st.composite
def near_instruments(draw, sec_types=NEAR_TYPES, max_size=6):
    """Hypothesis strategy: one to ``max_size`` instruments with distinct conIds, as row specs
    for ``definition`` / ``details``. Ticker, route, listing venue (IB leaves it blank for
    some), security type and conId all come from the near pools; ``valid`` names the route and
    up to three further venues that are neither the route nor the listing venue."""
    specs = []
    for con_id in draw(st.lists(st.sampled_from(NEAR_CONIDS), min_size=1, max_size=max_size, unique=True)):
        sec_type = draw(st.sampled_from(sec_types))
        route = draw(st.sampled_from(NEAR_VENUES))
        also_valid = draw(st.lists(st.sampled_from(NEAR_VENUES), max_size=3))
        specs.append(dict(
            con_id=con_id, symbol=draw(st.sampled_from(NEAR_TICKERS)), exchange=route,
            primary=draw(st.sampled_from(NEAR_VENUES[:-1] + ('',))),          # a listing venue is never SMART
            currency=draw(st.sampled_from(('USD', 'HKD', 'JPY', 'CAD'))), sec_type=sec_type,
            multiplier='' if sec_type == 'STK' else '100',
            valid=','.join(dict.fromkeys([route] + also_valid))))
    return specs


def listed_exactly(*rows: dict) -> Callable[[Contract], List[ContractDetails]]:
    """An IB that answers a question with exactly what it states and nothing near it: the rows
    whose conId, ticker, security type and currency ARE the ones asked for and whose route or
    listing venue IS the exchange asked for (an unset field is "any"). Unlike ``listings`` it
    has no SMART wildcard, so in a test that uses it every near answer is production's own."""
    def answer(contract: Contract) -> List[ContractDetails]:
        return [details(**row) for row in rows
                if contract.conId in (0, row['con_id'])
                and contract.symbol in ('', row['symbol'])
                and contract.secType in ('', row.get('sec_type', 'STK'))
                and contract.currency in ('', row['currency'])
                and contract.exchange in ('', row['exchange'], row['primary'])]
    return answer


# ---------------------------------------------------------------------------
# trader_service, as the SDK reaches it
# ---------------------------------------------------------------------------

class Service:
    """trader_service's resolution surface: the real API and Trader methods over a real
    catalogue, and a scripted IB. Everything asked of IB and every contract that reaches an
    order or a quote is recorded."""

    def __init__(self, accessor: UniverseAccessor,
                 ib: Optional[Callable[[Contract], Iterable[ContractDetails]]] = None):
        self.accessor = accessor
        self.ib_script = ib or (lambda contract: [])
        self.ib_requests: List[Contract] = []
        self.local_questions: List[tuple] = []
        self.local_answers: List[list] = []        # the rows served for each of those questions
        self.orders: List[dict] = []
        self.snapshots: List[Contract] = []
        trader = object.__new__(Trader)
        trader.universe_accessor = accessor

        async def req_contract_details(contract):
            self.ib_requests.append(contract)
            return list(self.ib_script(contract))

        trader.client = SimpleNamespace(ib=SimpleNamespace(reqContractDetailsAsync=req_contract_details))
        self.trader = trader
        self.api = TraderServiceApi(trader)

    # --- the RPC surface the SDK uses for resolution, orders and quotes ---
    def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
        self.local_questions.append((symbol, exchange, universe, sec_type))
        self.local_answers.append(None)            # a refusal (conflicting multipliers) leaves None
        rows = asyncio.run(self.api.resolve_symbol(symbol, exchange, universe, sec_type))
        self.local_answers[-1] = list(rows)
        return rows

    def resolve_contract(self, contract):
        return asyncio.run(self.api.resolve_contract(contract))

    def get_status(self):
        return {'ib_upstream_connected': True}

    def place_order_simple(self, **kwargs):
        self.orders.append(kwargs)
        return SuccessFail.success(obj=None)

    def get_snapshot(self, contract, delayed):
        self.snapshots.append(contract)
        # bid != ask != last: a quote, not a unit fixture.
        return new_ticker(contract, bid=1.0712, bidSize=2_000_000.0, ask=1.0716, askSize=1_500_000.0,
                          last=1.0714, open=1.0690, high=1.0731, low=1.0688, close=1.0701)

    # --- what was asked and what went out, in comparable form ---
    def asked_of_ib(self) -> List[tuple]:
        return [(c.symbol, c.secType, c.exchange, c.currency) for c in self.ib_requests]

    def sent_conids(self) -> List[int]:
        return [order['contract'].conId for order in self.orders]


class _Wire:
    """What ``RPCClient.rpc()`` hands the SDK: attribute access is a remote call. Arguments and
    results cross the real codec, so the SDK sees what it would see from a socket (a tuple is a
    list, a definition is whatever the restricted unpickler rebuilds). Only methods the real
    service exposes as RPC are callable."""

    def __init__(self, service: Service):
        self._service = service

    def __getattr__(self, name):
        endpoint = getattr(TraderServiceApi, name, None)
        if not getattr(endpoint, '_is_rpc_method', False):
            raise AttributeError(f'{name} is not an RPC method of TraderServiceApi')
        method = getattr(self._service, name)

        def call(*args, **kwargs):
            sent_args, sent_kwargs = unpack(pack([list(args), kwargs]))
            return unpack(pack(method(*sent_args, **sent_kwargs)))
        return call


def sdk_for(service: Service) -> MMR:
    """A real MMR whose RPC client is the wire above (no socket, no config file)."""
    sdk = MMR.__new__(MMR)
    wire = _Wire(service)
    sdk._client = SimpleNamespace(is_setup=True, rpc=lambda **kwargs: wire)
    sdk._contract_map, sdk._position_map = {}, {}
    sdk._contract_by_conid, sdk._ambiguous_symbols = {}, set()
    return sdk


def catalogue_config(monkeypatch, db_path: str, **extra) -> dict:
    """Point the CLI's own ``Container.instance().config()`` at a temp catalogue.

    The CLI handlers open their own UniverseAccessor from that config; without this they
    would read the developer's ~/.config/mmr/trader.yaml.
    """
    from trader import container as container_module
    config = {'duckdb_path': db_path, 'universe_library': LIBRARY}
    config.update(extra)
    monkeypatch.setattr(container_module.Container, 'instance',
                        classmethod(lambda cls: SimpleNamespace(config=lambda: config)))
    return config


def run_cli(sdk, capsys, *argv, parser=None) -> str:
    """Run one command as ``mmr <argv>`` dispatches it (the real parser, the real dispatch) and
    return what the COMMAND printed on stdout, whitespace-normalised.

    Log records are switched off for the call: under pytest the console log handler writes to
    the same stream, and a test that looks for a word in the command's answer must not find it
    in a DEBUG line. The width is fixed so a table cell is never cut. The CLI's two process
    globals (JSON mode, the exit code a one-shot process would return) are put back, so a test
    that runs later in the same process does not inherit this command's.

    ``parser``: a parser ``mmr_cli.build_parser()`` built earlier, for a test that runs some
    hundred commands - building the real parser is most of what one command costs here. By
    default a new one is built for the command, as a one-shot process does.
    """
    from trader import mmr_cli
    capsys.readouterr()
    args = (parser or mmr_cli.build_parser()).parse_args(list(argv))
    columns = os.environ.get('COLUMNS')
    os.environ['COLUMNS'] = '240'
    was_disabled = logging.root.manager.disable
    cli_globals = (mmr_cli._json_mode, mmr_cli._exit_code)
    logging.disable(logging.CRITICAL)
    try:
        mmr_cli.dispatch(sdk, args)
    finally:
        logging.disable(was_disabled)
        mmr_cli._json_mode, mmr_cli._exit_code = cli_globals
        if columns is None:
            os.environ.pop('COLUMNS', None)
        else:
            os.environ['COLUMNS'] = columns
    return ' '.join(capsys.readouterr().out.split())


@contextlib.contextmanager
def quiet_logs():
    """Log records switched off for the block, and put back after it. A property that puts some
    hundred questions to the service would otherwise bury its one failing example under the
    service's DEBUG and "not found" lines: the console handler writes them to the stdout pytest
    captures and prints for a failing test."""
    was_disabled = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        yield
    finally:
        logging.disable(was_disabled)


def json_cli(sdk, capsys, *argv):
    """``mmr --json <argv>``: the one JSON document the command prints, parsed."""
    out = run_cli(sdk, capsys, '--json', *argv)
    assert out, f'`mmr --json {" ".join(argv)}` printed nothing on stdout'
    return json.loads(out)


def stored(db_path: str, name: str) -> List[SecurityDefinition]:
    """What a NEW process reads for a universe (a fresh accessor: no cache)."""
    return list(UniverseAccessor(db_path, LIBRARY).get(name).security_definitions)


def stored_ids(db_path: str, name: str) -> List[tuple]:
    return [(d.conId, d.primaryExchange or d.exchange, d.currency) for d in stored(db_path, name)]


class MemoryStore:
    """A catalogue kept in memory: the four methods ``UniverseAccessor`` calls on its object
    store, over a dict.

    For properties that draw a whole catalogue per example. A DuckDB write and a cold read cost
    tens of milliseconds each on a busy machine, and a question the catalogue cannot answer is
    never remembered, so a few hundred generated near misses over generated catalogues would
    take minutes. Everything the accessor - or a CLI handler - DECIDES is still production code
    (which universes are asked and in which order, which rows answer, what is remembered, what
    is written back); only where the stored objects are kept is replaced, with the store's own
    behaviour: a read is a new object every time (a caller cannot change what is stored by
    changing what it read, so a handler that forgets to write has stored nothing), names are
    listed in code-point order, and deleting a name that is not there is not an error.

    The example tests beside each such property read and write a DuckDB file.
    """

    def __init__(self, universes: Optional[dict] = None):
        self._objects: dict = {}
        for name, rows in (universes or {}).items():
            self.write(name, Universe(name, list(rows)))

    def read(self, key):
        return copy.deepcopy(self._objects.get(key))

    def write(self, key, data, **kwargs):
        self._objects[key] = copy.deepcopy(data)

    def delete(self, key):
        self._objects.pop(key, None)

    def list_symbols(self) -> List[str]:
        return sorted(self._objects)

    def rows(self, name: str) -> List[SecurityDefinition]:
        """What the store holds for a universe now (what ``stored`` is for a DuckDB file)."""
        universe = self._objects.get(name)
        return list(universe.security_definitions) if universe is not None else []
