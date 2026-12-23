"""What a trader.yaml states that trader_service does not understand - pure, so it can be verified.

THE HARM
    An operator writes ``require_proposal_approval: true``, an approver threshold or a risk
    limit into trader.yaml and trades believing it is in force. With the key one letter off,
    stated twice, or holding a value of the wrong kind, the file loaded, the service started
    and the setting silently was not in force (BUG-90); a threshold of NaN or infinity made
    every comparison False, so the approver tier never asked for a key (BUG-28).

THE RULE (owner decision 15, 2026-12-13: "start, ERROR, refuse opens (never exits) until the
file is understood ... 0 is the only off for the approver tier")
    A FINDING is one of:

      * a top-level key that no component reads (``KNOWN_TOP_LEVEL_KEYS``);
      * a top-level key the file states more than once - YAML keeps the last value without a
        word, and the parsed document cannot show it: the loader hands the duplicates in;
      * ``risk_limits`` that is not a mapping; a key inside it that is not a limit; a limit
        value ``gate_decision.coerce_limit`` refuses;
      * a ``require_proposal_approval`` that is not a YAML boolean;
      * an ``approver_required_above_usd`` that is not a finite number >= 0 (a boolean, text,
        NaN, an infinity and a negative number are none);
      * an ``opening_quote_max_age_s`` that is not a number of seconds from 1 to 86400 (made
        by the Trader on the value it holds, not by ``config_findings`` on the document);
      * an ``ib_market_data_type`` that is not one of the whole numbers 1, 2, 3, 4 (made by
        the Trader on the value it holds, likewise).

    trader_service STARTS on such a file, says every finding at ERROR, and refuses every order
    the server classifies as an OPENING until it is restarted on a file with none. An exit is
    never asked. A refusal to start would take the service's exits with it.

    A key that is stated with no value (YAML null) is, for ``risk_limits``, no statement at
    all: the limits loader has always read an empty section as "the code defaults". For the two
    policy keys it is a finding: null is neither a boolean nor an amount.

THE WORDS
    Callers file a failed reply by its words (``submission_outcome``: 'refus', 'reject',
    'unknown', 'timeout', 'connection', ...). ``refusal_text`` therefore never carries one:
    the sentence is fixed, and a key whose NAME holds such a word is not quoted in it (the
    ERROR in the service's log and ``status()['config_findings']`` name every key in full).

Nothing here does I/O. The contracts are ``deal.pre`` / ``deal.ensure`` with ``deal.safe``,
never ``deal.has()`` or ``deal.pure``: those replace the process's sockets and streams around
every call, and ``refusal_text`` and ``usable_threshold`` run inside trader_service at order
time.
"""

import math
import sys
from collections.abc import Mapping
from dataclasses import fields
from typing import Any, Dict, FrozenSet, NamedTuple, Optional, Tuple, Union

import deal

from trader.trading.gate_decision import GateLimits, coerce_limit

# -- the kinds of finding ---------------------------------------------------

UNREAD = 'unread-key'                   # a top-level key no component reads
TWICE = 'key-stated-twice'              # a top-level key the file states more than once
NOT_A_MAPPING = 'limits-not-a-mapping'  # risk_limits is not a mapping
NO_LIMIT = 'no-such-limit'              # a key inside risk_limits that is not a limit
BAD_LIMIT = 'unusable-limit'            # a limit value coerce_limit refuses
NOT_A_FLAG = 'flag-not-a-boolean'       # require_proposal_approval is not true / false
NOT_AN_AMOUNT = 'threshold-not-an-amount'   # approver_required_above_usd is no amount
# opening_quote_max_age_s is no number of seconds from 1 to 86400 (owner decision 7; the
# value's own rule is trader/trading/quote_usability.max_age_seconds). A finding on the
# value a Trader HOLDS only: Trader.__init__ makes it, from the file or the environment.
NOT_A_QUOTE_AGE = 'quote-age-not-a-bound'
# ib_market_data_type is not 1, 2, 3 or 4 (owner decision 33: the type the connection is set
# to at connect is a named setting). A finding on the value a Trader HOLDS only, as above.
NOT_A_MARKET_DATA_TYPE = 'market-data-type-not-a-type'
KINDS = (UNREAD, TWICE, NOT_A_MAPPING, NO_LIMIT, BAD_LIMIT, NOT_A_FLAG, NOT_AN_AMOUNT, NOT_A_QUOTE_AGE,
         NOT_A_MARKET_DATA_TYPE)

SECTION = 'risk_limits'
GATE = 'require_proposal_approval'
TIER = 'approver_required_above_usd'
QUOTE_AGE = 'opening_quote_max_age_s'
MARKET_DATA_TYPE = 'ib_market_data_type'

# Every top-level key of trader.yaml that something reads. A LITERAL: a pure module cannot
# import the Trader, the strategy runtime and the data service to assemble it.
# tests/test_config_findings.py holds it to its three sources and to nothing else:
#   1. trader.config.MMRConfig()._FLAT_KEY_MAP;
#   2. the constructor parameters of the classes the Container resolves (Trader,
#      StrategyRuntime, DataService) - `config_findings` excepted, which is the Container's
#      own statement and never the file's;
#   3. READ_BY_NAME, the keys read by name elsewhere.
# and to the shipped template: every key of config_defaults/trader.yaml is known.
READ_BY_NAME = frozenset({
    'risk_limits',                                              # RiskLimits.load
    'default_data_source', 'equity_decimation',                 # trader/mmr_cli.py
    'sec_api_key',                                              # scripts/fetch_fundamentals.py
    'zmq_data_rpc_server_address', 'zmq_data_rpc_server_port',  # the data service's clients
    'pycron_config_file', 'pycron_server_address', 'pycron_server_port',
})
KNOWN_TOP_LEVEL_KEYS = frozenset({
    # -- MMRConfig._FLAT_KEY_MAP
    'config_file', 'duckdb_path', 'history_duckdb_path', 'ib_account', 'ib_live_account',
    'ib_live_port', 'ib_paper_account', 'ib_paper_port', 'ib_server_address', 'ib_server_port',
    'logfile', 'massive_api_key', 'massive_delayed', 'massive_feed', 'pycron_config_file',
    'pycron_server_address', 'pycron_server_port', 'root_directory', 'strategies_directory',
    'strategy_config_file', 'strategy_runtime_ib_client_id', 'trading_mode',
    'trading_runtime_ib_client_id', 'twelvedata_api_key', 'universe_library',
    'zmq_messagebus_server_address', 'zmq_messagebus_server_port', 'zmq_pubsub_server_address',
    'zmq_pubsub_server_port', 'zmq_rpc_server_address', 'zmq_rpc_server_port',
    'zmq_strategy_rpc_server_address', 'zmq_strategy_rpc_server_port',
    # -- constructor parameters of Trader, StrategyRuntime, DataService and TriggerService not named above
    'approver_key', 'approver_required_above_usd', 'gateway_lost_after_s', 'ib_market_data_type',
    'opening_quote_max_age_s', 'paper_trading', 'proposal_ttl_hours', 'require_proposal_approval', 'simulation',
    'strategy_callback_timeout_s', 'strategy_isolate_callbacks', 'strategy_max_frame_bytes',
    'strategy_memory_limit_bytes', 'strategy_startup_timeout_s', 'trader_config',
    'zmq_data_rpc_server_address', 'zmq_data_rpc_server_port', 'zmq_trigger_rpc_server_port',
    # -- read by name elsewhere (READ_BY_NAME) and not named above
    'risk_limits', 'default_data_source', 'equity_decimation', 'sec_api_key',
})
LIMIT_NAMES = frozenset(limit.name for limit in fields(GateLimits))

# Words by which a caller files a failed reply (trader/trading/submission_outcome.py, the
# SDK's approve, Trader._run_order_intent): matched case-insensitively, anywhere in the text.
FILING_WORDS = ('unknown', 'refus', 'reject', 'connection', 'timeout', 'timed out', 'margin',
                'leverage', 'risk gate', 'deferred')
_UNNAMED = 'a key (named in the log of trader_service)'


class Finding(NamedTuple):
    """One thing the file states that is not understood. ``key`` is the top-level key, or
    the key inside ``risk_limits``; ``lines`` the lines a key stated twice stands on."""
    kind: str
    key: str
    lines: Tuple[int, ...] = ()

    @property
    def sentence(self) -> str:
        """The finding in full, for the service's log and for ``status()``."""
        return _phrase(self.kind, f"key '{self.key}'", self.lines)


def _lines(lines: Tuple[int, ...]) -> str:
    numbers = [str(line) for line in lines]
    if len(numbers) < 2:
        return ''.join(numbers)
    return ', '.join(numbers[:-1]) + ' and ' + numbers[-1]


def _phrase(kind: str, named: str, lines: Tuple[int, ...]) -> str:
    if kind == UNREAD:
        return f'{named} is read by no component'
    if kind == TWICE:
        return f'{named} is stated on lines {_lines(lines)}'
    if kind == NO_LIMIT:
        return f'{named} inside {SECTION} is no limit'
    if kind == BAD_LIMIT:
        return f'{named} inside {SECTION} is not a usable limit'
    if kind == NOT_A_MAPPING:
        return f"'{SECTION}' is not a mapping"
    if kind == NOT_A_FLAG:
        return f"'{GATE}' is not true or false"
    if kind == NOT_A_QUOTE_AGE:
        return f"'{QUOTE_AGE}' is not a number of seconds from 1 to 86400"
    if kind == NOT_A_MARKET_DATA_TYPE:
        return f"'{MARKET_DATA_TYPE}' is not 1, 2, 3 or 4"
    return f"'{TIER}' is not an amount"


def _files_a_reply(text: str) -> bool:
    lowered = text.lower()
    return any(word in lowered for word in FILING_WORDS)


# What YAML can state under a key, as far as the rule looks: a scalar, or a section of them.
_Scalar = Union[bool, int, float, str, None]
_Stated = Union[bool, int, float, str, None, Dict[str, _Scalar]]


def _is_amount(value: Any) -> bool:
    """A finite number >= 0 that is not a boolean - and, for a whole number, one a float can
    hold (``float(10 ** 400)`` raises; YAML reads an integer of any length)."""
    if isinstance(value, bool):
        return False
    if isinstance(value, float):
        return math.isfinite(value) and value >= 0
    if isinstance(value, int):
        return 0 <= value <= _LARGEST_WHOLE_AMOUNT
    return False


_LARGEST_WHOLE_AMOUNT = int(sys.float_info.max)


@deal.safe
@deal.ensure(lambda _: _.result is None or (math.isfinite(_.result) and _.result >= 0),
             message='a usable threshold is a finite amount that is not negative')
@deal.ensure(lambda _: _.result is None or (not isinstance(_.value, (bool, str)) and _.result == float(_.value)),
             message='a usable threshold is the number that was written: a boolean is no amount and text is not coerced')
@deal.ensure(lambda _: (_.result is not None) == _is_amount(_.value),
             message='there is a threshold exactly for a finite number >= 0 that is not a boolean')
def usable_threshold(value: _Stated) -> Optional[float]:
    """``approver_required_above_usd`` as an amount, or ``None`` when it is not one.

    A float exactly for a finite number >= 0 that is not a boolean. ``True`` is not 1.0,
    ``False`` is not "off", numeric text is not coerced, NaN and the infinities are no amount
    (``x > nan`` is False for every x: the tier would never ask for a key), a negative number
    is not "off": 0 is the only way to say off.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, int):
        # Not math.isfinite: it converts, and raises for a whole number no float can hold.
        return float(value) if 0 <= value <= _LARGEST_WHOLE_AMOUNT else None
    if not math.isfinite(value) or value < 0:
        return None
    return value


def _limit_is_usable(key: Any, value: Any) -> bool:
    try:
        coerce_limit(key, value)
    except Exception:       # noqa: BLE001 - whatever coercion raises, the value is not a limit
        return False
    return True


@deal.safe
@deal.pre(lambda document, known, limit_names, duplicates=(): all(
    isinstance(pair, tuple) and len(pair) == 2 and isinstance(pair[1], tuple) for pair in duplicates),
    message='the loader hands each key stated twice as (key, the lines it stands on)')
@deal.ensure(lambda _: all(finding.kind in KINDS for finding in _.result))
@deal.ensure(lambda _: all(any(finding.kind == UNREAD and finding.key == str(key) for finding in _.result)
                           for key in _.document if key not in _.known),
             message='every top-level key that nothing reads is a finding')
@deal.ensure(lambda _: all(any(finding.kind == TWICE and finding.key == str(key) for finding in _.result)
                           for key, _lines_of in _.duplicates),
             message='every key the loader saw twice is a finding')
@deal.ensure(lambda _: bool(_.result) or (
    all(key in _.known for key in _.document)
    and (GATE not in _.document or isinstance(_.document[GATE], bool))
    and (TIER not in _.document or usable_threshold(_.document[TIER]) is not None)
    and (_.document.get(SECTION) is None or isinstance(_.document[SECTION], Mapping))),
    message='a document with no finding has known keys only, a boolean flag, an amount for the threshold '
            'and a mapping (or nothing) for the limits')
def config_findings(document: Mapping[str, _Stated], known: FrozenSet[str], limit_names: FrozenSet[str],
                    duplicates: Tuple[Tuple[str, Tuple[int, ...]], ...] = ()) -> Tuple[Finding, ...]:
    """Every finding of ``document`` - a trader.yaml as loaded - in the order the file states
    them: top-level keys nothing reads, keys stated twice (``duplicates``: (key, the lines it
    stands on), from the loader), then the limits section and the two policy values."""
    found = [Finding(UNREAD, str(key)) for key in document if key not in known]
    found += [Finding(TWICE, str(key), tuple(lines)) for key, lines in duplicates]
    section = document.get(SECTION)
    if section is not None:
        if not isinstance(section, Mapping):
            found.append(Finding(NOT_A_MAPPING, SECTION))
        else:
            for key, value in section.items():
                if key not in limit_names:
                    found.append(Finding(NO_LIMIT, str(key)))
                elif not _limit_is_usable(key, value):
                    found.append(Finding(BAD_LIMIT, str(key)))
    return tuple(found) + held_findings(document.get(GATE, False), document.get(TIER, 0))


@deal.safe
@deal.ensure(lambda _: (Finding(NOT_A_FLAG, GATE) in _.result) == (not isinstance(_.flag, bool)))
@deal.ensure(lambda _: (Finding(NOT_AN_AMOUNT, TIER) in _.result) == (usable_threshold(_.threshold) is None))
@deal.ensure(lambda _: len(_.result) <= 2)
def held_findings(flag: _Stated, threshold: _Stated) -> Tuple[Finding, ...]:
    """The findings on the two policy VALUES - as a file states them, or as a Trader holds
    them (which is what catches ``APPROVER_REQUIRED_ABOVE_USD=nan`` in the environment)."""
    found = []
    if not isinstance(flag, bool):
        found.append(Finding(NOT_A_FLAG, GATE))
    if usable_threshold(threshold) is None:
        found.append(Finding(NOT_AN_AMOUNT, TIER))
    return tuple(found)


@deal.safe
@deal.ensure(lambda _: (_.result is None) == (len(_.findings) == 0),
             message='there is a sentence exactly when there is a finding')
@deal.ensure(lambda _: _.result is None or not _files_a_reply(_.result),
             message='the sentence carries no word a caller files a reply by')
@deal.ensure(lambda _: _.result is None or (
    _.result.startswith(f'trader.yaml is not understood ({len(_.findings)} finding(s): ')
    and _.result.endswith('); new exposure is disabled until trader_service is restarted on a corrected file')),
    message='the sentence is the fixed one')
def refusal_text(findings: Tuple[Finding, ...]) -> Optional[str]:
    """What an OPENING is told while a finding stands, or ``None`` when none does.

    Fixed, because callers file replies by their words: the count, the first three findings,
    and what ends it. A key whose name would itself be read as such a word is not quoted.
    """
    if not findings:
        return None
    spoken = []
    for finding in findings[:3]:
        phrase = finding.sentence
        if _files_a_reply(phrase):
            phrase = _phrase(finding.kind, _UNNAMED, finding.lines)
        spoken.append(phrase)
    return (f'trader.yaml is not understood ({len(findings)} finding(s): {"; ".join(spoken)}); '
            'new exposure is disabled until trader_service is restarted on a corrected file')


# What an opening is told when the approver threshold the Trader HOLDS is no amount. Asked
# after the exit exemption, with or without a key (Trader.enforce_approver_tier).
TIER_REFUSAL = (f"'{TIER}' is not an amount, so the approver tier cannot be judged; new exposure is disabled "
                'until trader_service is restarted on a usable value (0 is the only way to switch the tier off)')
