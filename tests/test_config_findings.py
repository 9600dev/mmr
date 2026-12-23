"""A trader.yaml that is not understood: what a finding is, who is told, and what is refused.

Owner decision 15 (2026-12-13): "Start, refuse opens (recommended): start, ERROR, refuse opens
(never exits) until the file is understood; ... 0 is the only off for the approver tier".
BUG-90 (a misspelt or mistyped policy key was ignored or passed through without a word) and
BUG-28 (a NaN or infinite threshold switched the approver tier off).

The pure rule is ``trader/trading/config_findings.py``; the loader that sees a key stated twice
and the hand-over are ``trader/container.py``; the refusal is ``Trader.opening_config_error``,
asked in ``Trader.margin_checks`` and at the placement chokepoint for a non-exit token, and
``Trader.enforce_approver_tier`` for the threshold. Exits through the real stack, on the tree
before the change and on this one: tests/test_exits_with_a_trader_yaml_that_is_not_understood.py.
"""
import asyncio
import inspect
import io
import logging
import math
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from hypothesis import given, settings
from hypothesis import strategies as st

import trader.mmr_cli as mmr_cli
from test_chokepoint_sink_evidence import _REAL_RECORD, _REASONS, _close_coordinated, _opening_orders, _spend
from review.test_review_order_contract import _coordinated_trader, _stock
from trader.common.ib_compat import new_market_order
from trader.config import MMRConfig
from trader.container import Container, load_recording_duplicates
from trader.trading import config_findings as rule
from trader.trading.approved_order import ExitReason, mint_approved_order
from trader.trading.config_findings import (
    BAD_LIMIT, FILING_WORDS, GATE, KNOWN_TOP_LEVEL_KEYS, LIMIT_NAMES, NO_LIMIT, NOT_A_FLAG, NOT_A_MAPPING,
    NOT_AN_AMOUNT, READ_BY_NAME, SECTION, TIER, TIER_REFUSAL, TWICE, UNREAD, Finding, config_findings,
    held_findings, refusal_text, usable_threshold,
)
from trader.trading.risk_gate import RiskLimits
from trader.trading.trading_runtime import Trader

TEMPLATE = Path(__file__).resolve().parents[1] / 'config_defaults' / 'trader.yaml'
NAN, INF = float('nan'), float('inf')
START = 'trader.yaml is not understood ('
END = '); new exposure is disabled until trader_service is restarted on a corrected file'


def findings_of(document, duplicates=()):
    return config_findings(document, KNOWN_TOP_LEVEL_KEYS, LIMIT_NAMES, duplicates)


def template() -> dict:
    return yaml.safe_load(TEMPLATE.read_text())


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The known keys: three sources, and nothing else
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestTheKnownKeys:
    def test_they_are_the_typed_config_the_resolved_constructors_and_the_keys_read_by_name(self):
        """A key that IS read and is missing here stops every opening after an upgrade; a key
        that is here and read by nothing is a typo nobody is told about."""
        from trader.data_service import DataService
        from trader.strategy.strategy_runtime import StrategyRuntime
        from trader.triggers.service import TriggerService
        parameters = set()
        for resolved in (Trader, StrategyRuntime, DataService, TriggerService):
            parameters |= {
                name for name, parameter in inspect.signature(resolved.__init__).parameters.items()
                if name != 'self' and parameter.kind not in (parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD)}
        assert 'config_findings' in parameters          # the Trader takes it ...
        parameters.discard('config_findings')           # ... from the Container, never from the file
        assert KNOWN_TOP_LEVEL_KEYS == frozenset(MMRConfig()._FLAT_KEY_MAP) | parameters | READ_BY_NAME

    def test_every_key_of_the_shipped_template_is_known_and_it_has_no_finding(self):
        text = TEMPLATE.read_text()
        assert set(template()) <= KNOWN_TOP_LEVEL_KEYS
        _document, duplicates = load_recording_duplicates(io.StringIO(text))
        assert duplicates == () and findings_of(template()) == ()

    def test_the_commented_risk_limits_block_of_the_template_states_limits_only(self):
        lines = TEMPLATE.read_text().splitlines()
        start = lines.index('# risk_limits:')
        block = ['risk_limits:'] + [line[1:] for line in lines[start + 1:] if line.startswith('#   ')]
        stated = yaml.safe_load('\n'.join(block))['risk_limits']
        assert stated and set(stated) <= LIMIT_NAMES
        assert findings_of({**template(), 'risk_limits': stated}) == ()

    def test_the_limit_names_are_the_fields_the_loader_reads(self):
        import dataclasses
        assert LIMIT_NAMES == {field.name for field in dataclasses.fields(RiskLimits)}


# ═════════════════════════════════════════════════════════════════════════════════════════════
# What a finding is (rule 1)
# ═════════════════════════════════════════════════════════════════════════════════════════════

# (value, is it a threshold?) - "a float exactly for finite numbers >= 0 that are not booleans".
THRESHOLDS = [
    (0, True), (0.0, True), (-0.0, True), (1, True), (5000, True), (2500.5, True), (1e12, True), (1e-9, True),
    (10 ** 20, True), (10 ** 400, False), (-(10 ** 400), False),     # YAML reads a whole number of any length
    (-1, False), (-0.01, False), (-5000, False), (NAN, False), (INF, False), (-INF, False),
    (True, False), (False, False), ('5000', False), ('0', False), ('', False), ('5,000', False), ('nan', False),
    (None, False), ([5000], False), ({'usd': 5000}, False), ((5000,), False),
]
# (value, is it a flag?) - "a require_proposal_approval that is not a YAML boolean".
FLAGS = [(True, True), (False, True), ('true', False), ('false', False), ('', False), (0, False), (1, False),
         (1.0, False), (NAN, False), (None, False), ([True], False), ({}, False)]


class TestWhatAFindingIs:
    @pytest.mark.parametrize('value, usable', THRESHOLDS, ids=lambda case: repr(case))
    def test_a_threshold_is_a_finite_number_that_is_not_negative_and_not_a_boolean(self, value, usable):
        got = usable_threshold(value)
        if usable:
            assert type(got) is float and got == value
        else:
            assert got is None

    def test_true_is_not_one_false_is_not_off_and_numeric_text_is_not_coerced(self):
        assert usable_threshold(True) is None and usable_threshold(False) is None
        assert usable_threshold('5000') is None and usable_threshold('0') is None

    @pytest.mark.parametrize('value, usable', THRESHOLDS, ids=lambda case: repr(case))
    def test_a_threshold_that_is_no_amount_is_a_finding_and_an_amount_is_none(self, value, usable):
        expected = () if usable else (Finding(NOT_AN_AMOUNT, TIER),)
        assert findings_of({**template(), TIER: value}) == expected
        assert held_findings(False, value) == expected

    @pytest.mark.parametrize('value, usable', FLAGS, ids=lambda case: repr(case))
    def test_a_flag_that_is_not_a_yaml_boolean_is_a_finding(self, value, usable):
        expected = () if usable else (Finding(NOT_A_FLAG, GATE),)
        assert findings_of({**template(), GATE: value}) == expected
        assert held_findings(value, 0) == expected

    @given(key=st.sampled_from(sorted(KNOWN_TOP_LEVEL_KEYS)), kind=st.sampled_from(['drop', 'double', 'swap', 'hyphen', 'append']),
           position=st.integers(min_value=0, max_value=200))
    @settings(max_examples=200, deadline=None)
    def test_one_slip_of_the_hand_in_any_known_key_is_a_finding_that_names_it(self, key, kind, position):
        """The spec's own generator (tests/invariants/test_policy_keys.py): one letter dropped,
        doubled or swapped, an underscore typed as a hyphen, a letter added."""
        i = position % len(key)
        slipped = {'drop': key[:i] + key[i + 1:], 'double': key[:i] + key[i] + key[i:],
                   'swap': key[:max(i - 1, 0)] + key[max(i - 1, 0):max(i - 1, 0) + 2][::-1] + key[max(i - 1, 0) + 2:],
                   'hyphen': key.replace('_', '-', 1), 'append': key + 's'}[kind]
        document = {name: value for name, value in template().items() if name != key}
        document[slipped] = True
        found = findings_of(document)
        if slipped in KNOWN_TOP_LEVEL_KEYS:
            return                               # by chance another real key (or the key itself)
        assert Finding(UNREAD, slipped) in found
        assert f"key '{slipped}' is read by no component" in [finding.sentence for finding in found]

    @pytest.mark.parametrize('section, expected', [
        (None, ()),                                                     # stated with no value: no limit stated
        ({}, ()),
        ({'max_open_orders': 3, 'max_daily_loss': 250.0}, ()),
        ('max_open_orders: 3', (Finding(NOT_A_MAPPING, SECTION),)),
        ([{'max_open_orders': 3}], (Finding(NOT_A_MAPPING, SECTION),)),
        (0, (Finding(NOT_A_MAPPING, SECTION),)),
        ({'max_open_order': 3}, (Finding(NO_LIMIT, 'max_open_order'),)),
        ({'max_open_orders': 3, 'max-daily-loss': 250.0}, (Finding(NO_LIMIT, 'max-daily-loss'),)),
        ({'max_daily_loss': NAN}, (Finding(BAD_LIMIT, 'max_daily_loss'),)),
        ({'max_daily_loss': -1}, (Finding(BAD_LIMIT, 'max_daily_loss'),)),
        ({'max_open_orders': 2.5}, (Finding(BAD_LIMIT, 'max_open_orders'),)),
        ({'max_open_orders': True}, (Finding(BAD_LIMIT, 'max_open_orders'),)),
        ({'max_position_size_pct': 10}, (Finding(BAD_LIMIT, 'max_position_size_pct'),)),
        ({'max_daily_loss': 'a lot'}, (Finding(BAD_LIMIT, 'max_daily_loss'),)),
        ({'max_daily_loss': [250]}, (Finding(BAD_LIMIT, 'max_daily_loss'),)),
    ], ids=lambda case: repr(case)[:60])
    def test_the_limits_section(self, section, expected):
        assert findings_of({**template(), SECTION: section}) == expected

    def test_a_misspelt_section_name_is_a_key_nothing_reads(self):
        found = findings_of({**template(), 'risk_limit': {'max_open_orders': 1}})
        assert found == (Finding(UNREAD, 'risk_limit'),)

    def test_every_finding_of_a_file_is_found_not_only_the_first(self):
        document = {**template(), 'aproval': 1, GATE: 'yes', TIER: -1, SECTION: {'max_x': 1, 'max_daily_loss': NAN}}
        duplicates = ((GATE, (27, 190)),)
        assert findings_of(document, duplicates) == (
            Finding(UNREAD, 'aproval'), Finding(TWICE, GATE, (27, 190)), Finding(NO_LIMIT, 'max_x'),
            Finding(BAD_LIMIT, 'max_daily_loss'), Finding(NOT_A_FLAG, GATE), Finding(NOT_AN_AMOUNT, TIER))


# ═════════════════════════════════════════════════════════════════════════════════════════════
# A key stated twice: seen while loading, or not at all
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestAKeyStatedTwice:
    @pytest.mark.parametrize('key, again', [
        (GATE, 'true'), (GATE, 'false'), (TIER, '0'), (TIER, '5000'), ('proposal_ttl_hours', '24'),
        (SECTION, '{max_open_orders: 3}'), (SECTION, '{max_open_orders: 4}')])
    def test_the_template_with_a_key_appended_again_has_one_finding_naming_both_lines(self, key, again):
        text = TEMPLATE.read_text()
        if key == SECTION:
            text += f'{SECTION}: {{max_open_orders: 3}}\n'
        first = next(n for n, line in enumerate(text.splitlines(), 1) if line.startswith(f'{key}:'))
        text += f'{key}: {again}\n'
        last = len(text.splitlines())
        document, duplicates = load_recording_duplicates(io.StringIO(text))
        assert duplicates == ((key, (first, last)),)
        assert document == yaml.safe_load(text)                 # the value kept is the last, as before
        found = findings_of(document, duplicates)
        assert found == (Finding(TWICE, key, (first, last)),)
        assert found[0].sentence == f"key '{key}' is stated on lines {first} and {last}"

    def test_the_parsed_document_cannot_show_it(self):
        """So it is not detected from the dictionary: without the loader's word, nothing."""
        text = TEMPLATE.read_text() + f'{GATE}: true\n{GATE}: false\n'
        document, duplicates = load_recording_duplicates(io.StringIO(text))
        assert document[GATE] is False and findings_of(document) == ()
        assert [key for key, _lines in duplicates] == [GATE] and len(duplicates[0][1]) == 3

    def test_a_key_inside_a_section_stated_twice_is_not_a_top_level_key_stated_twice(self):
        _document, duplicates = load_recording_duplicates(io.StringIO('a: {x: 1, x: 2}\nb: 1\n'))
        assert duplicates == ()

    def test_the_loader_is_a_safe_loader(self):
        with pytest.raises(yaml.YAMLError):
            load_recording_duplicates(io.StringIO('a: !!python/object/apply:os.system ["true"]\n'))
        assert load_recording_duplicates(io.StringIO('')) == (None, ())


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The words (rule 2): fixed, and never a word a caller files a reply by
# ═════════════════════════════════════════════════════════════════════════════════════════════

AWKWARD_KEYS = ['connection_timeout', 'unknown', 'max_leverage', 'margin', 'rejected_orders', 'refusals',
                'risk gate', 'DEFERRED', 'Timed Out', 'UNKNOWN:', 'x' * 300, "it's", '', '5']


class TestTheWords:
    def test_no_finding_no_sentence(self):
        assert refusal_text(()) is None

    def test_the_sentence_is_the_fixed_one(self):
        found = (Finding(UNREAD, 'require_proposal_aproval'), Finding(TWICE, GATE, (12, 40)),
                 Finding(NOT_AN_AMOUNT, TIER), Finding(NOT_A_FLAG, GATE))
        assert refusal_text(found) == (
            "trader.yaml is not understood (4 finding(s): key 'require_proposal_aproval' is read by no component; "
            "key 'require_proposal_approval' is stated on lines 12 and 40; 'approver_required_above_usd' is not an "
            'amount); new exposure is disabled until trader_service is restarted on a corrected file')

    @given(findings=st.lists(st.builds(
        Finding, st.sampled_from(rule.KINDS), st.one_of(st.sampled_from(AWKWARD_KEYS), st.text(max_size=30)),
        st.lists(st.integers(min_value=1, max_value=9999), min_size=2, max_size=4).map(tuple)), min_size=1, max_size=6))
    @settings(max_examples=300, deadline=None)
    def test_whatever_the_keys_are_called_it_carries_no_word_a_reply_is_filed_by(self, findings):
        text = refusal_text(tuple(findings))
        assert text.startswith(f'{START}{len(findings)} finding(s): ') and text.endswith(END)
        assert not [word for word in FILING_WORDS if word in text.lower()]
        assert 'UNKNOWN:' not in text and 'DEFERRED:' not in text

    def test_the_words_are_the_ones_the_callers_read(self):
        """trader/trading/submission_outcome.py's two lists, the marker of a deferral, and the
        two the brief adds (a refusal by the opening gates is 'margin' / 'leverage')."""
        from trader.trading import submission_outcome
        read = {word for words in (*submission_outcome._REFUSAL_WORDS.values(),
                                   *submission_outcome._AMBIGUITY_WORDS.values()) for word in words}
        assert read | {'deferred', 'margin', 'leverage'} == set(FILING_WORDS)

    def test_the_tiers_sentence_carries_none_either(self):
        assert not [word for word in FILING_WORDS if word in TIER_REFUSAL.lower()]

    def test_a_key_whose_name_is_such_a_word_is_named_in_full_where_nobody_files_by_it(self):
        finding = Finding(UNREAD, 'connection_timeout')
        assert finding.sentence == "key 'connection_timeout' is read by no component"
        assert 'connection' not in refusal_text((finding,))


# ═════════════════════════════════════════════════════════════════════════════════════════════
# From the file to the Trader: the real Container, the real constructor
# ═════════════════════════════════════════════════════════════════════════════════════════════

@pytest.fixture(autouse=True)
def _no_variable_decides_an_answer(monkeypatch):
    for name in ('TRADER_CONFIG', 'TRADING_MODE', 'REQUIRE_PROPOSAL_APPROVAL', 'APPROVER_REQUIRED_ABOVE_USD',
                 'CONFIG_FINDINGS', 'MMR_APPROVER_KEY', 'PROPOSAL_TTL_HOURS', 'IB_ACCOUNT', 'PAPER_TRADING'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(mmr_cli, '_config_findings_said', False)


@pytest.fixture
def site(tmp_path):
    """Write the shipped template (re-rooted into the scratch directory) with ``text`` appended
    and ``changes`` applied; returns (the Container on it, a way to resolve the Trader)."""
    def write(changes=None, text='', remove=()):
        document = {key: value for key, value in template().items() if key not in remove}
        document.update(
            trading_mode='paper', ib_paper_account='DU111', ib_live_account='U999', root_directory=str(tmp_path),
            config_file=str(tmp_path / 'trader.yaml'), logfile=str(tmp_path / 'trader.log'),
            duckdb_path=str(tmp_path / 'mmr.duckdb'), history_duckdb_path=str(tmp_path / 'history.duckdb'))
        document.update(changes or {})
        path = tmp_path / 'trader.yaml'
        path.write_text(yaml.safe_dump(document) + text)
        return path
    return write


def start(path) -> Trader:
    return Container(str(path)).resolve(Trader, simulation=False)


def opening_policy(trader):
    """The shared opening policy, as both order paths ask it."""
    return asyncio.run(trader.margin_checks(None, None))


class TestFromTheFileToTheTrader:
    def test_the_template_starts_a_trader_that_holds_no_finding(self, site):
        trader = start(site())
        assert trader.opening_config_error() is None and trader._config_findings == ()

    def test_a_misspelt_policy_key_starts_and_every_opening_is_refused_by_the_opening_policy(self, site, caplog):
        with caplog.at_level(logging.ERROR):
            trader = start(site({'require_proposal_aproval': True}, remove=(GATE,)))
        sentence = trader.opening_config_error()
        assert sentence == (f"{START}1 finding(s): key 'require_proposal_aproval' is read by no component{END}")
        refused = opening_policy(trader)
        assert (refused.approved, refused.reason) == (False, sentence)
        assert refused.checks == {'configuration': 'unevaluable:trader.yaml'}
        said = [record.getMessage() for record in caplog.records
                if record.levelno == logging.ERROR and 'trader.yaml is not understood' in record.getMessage()]
        assert len(said) == 1 and "key 'require_proposal_aproval' is read by no component" in said[0]

    def test_one_error_names_every_finding(self, site, caplog, monkeypatch):
        monkeypatch.setenv('APPROVER_REQUIRED_ABOVE_USD', 'nan')
        with caplog.at_level(logging.ERROR):
            trader = start(site({'aproval': True, SECTION: {'max_x': 1}}, text=f'{GATE}: true\n'))
        said = [record.getMessage() for record in caplog.records
                if record.levelno == logging.ERROR and record.getMessage().startswith('trader.yaml is not understood')]
        assert len(said) == 1 and '(4 finding(s))' in said[0]
        for part in ("key 'aproval' is read by no component", f"key '{GATE}' is stated on lines ",
                     "key 'max_x' inside risk_limits is no limit", f"'{TIER}' is not an amount"):
            assert part in said[0]
        assert len(trader._config_findings) == 4

    @pytest.mark.parametrize('variable, value', [('APPROVER_REQUIRED_ABOVE_USD', 'nan'),
                                                 ('APPROVER_REQUIRED_ABOVE_USD', 'inf'),
                                                 ('APPROVER_REQUIRED_ABOVE_USD', '-5000')])
    def test_a_value_that_arrives_through_the_environment_is_a_finding_on_what_the_trader_holds(
            self, site, monkeypatch, variable, value):
        monkeypatch.setenv(variable, value)
        container = Container(str(site()))
        assert container.findings == ()                         # the FILE is understood
        trader = container.resolve(Trader, simulation=False)
        assert trader._config_findings == (Finding(NOT_AN_AMOUNT, TIER),)
        assert opening_policy(trader).approved is False

    def test_a_finding_of_the_file_is_not_said_twice_for_the_value_the_trader_holds(self, site):
        trader = start(site({TIER: '5,000'}))
        assert trader._config_findings == (Finding(NOT_AN_AMOUNT, TIER),)

    def test_no_variable_and_no_key_of_the_file_replaces_the_containers_findings(self, site, monkeypatch, caplog):
        """``config_findings`` is the Container's own (Container._OWNED): CONFIG_FINDINGS in the
        environment is not read, and a ``config_findings:`` key in the file is itself a key
        nothing reads."""
        path = site({'require_proposal_aproval': True})
        monkeypatch.setenv('CONFIG_FINDINGS', '()')
        trader = start(path)
        assert trader._config_findings == (Finding(UNREAD, 'require_proposal_aproval'),)
        monkeypatch.delenv('CONFIG_FINDINGS')
        trader = start(site({'config_findings': []}))
        assert trader._config_findings == (Finding(UNREAD, 'config_findings'),)
        assert trader.opening_config_error() is not None

    def test_the_findings_are_those_of_the_start_and_do_not_end_when_the_file_is_corrected(self, site):
        """The values in force are still the ones read at start (rule 4)."""
        path = site({'require_proposal_aproval': True})
        trader = start(path)
        before = trader.opening_config_error()
        site()                                                   # the operator corrects the file ...
        import os
        os.utime(path, (1, 1))
        assert trader.opening_config_error() == before           # ... and the running service still says so
        assert opening_policy(trader).approved is False
        assert start(path).opening_config_error() is None        # a restart on the corrected file ends it

    def test_a_trader_built_without_a_container_holds_no_finding_of_a_file(self):
        bare = object.__new__(Trader)
        assert bare.opening_config_error() is None


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The approver tier (rule 5)
# ═════════════════════════════════════════════════════════════════════════════════════════════

def _tier(threshold, held=0, key='', configured='', force_open=False, action='BUY'):
    """``Trader.enforce_approver_tier`` on a Trader holding ``threshold``, with ``held`` shares
    of the instrument and an order worth 1,010 (10 at 101)."""
    trader = object.__new__(Trader)
    trader.approver_required_above_usd = threshold
    trader.approver_key = configured
    trader.order_reduces_exposure = lambda contract, act, quantity: (held > 0 and act == 'SELL') or (held < 0 and act == 'BUY')

    async def notional(*_arguments):
        return 1010.0, True
    trader._tier_notional = notional
    return asyncio.run(trader.enforce_approver_tier(_stock(), action, 10, 'MARKET', None, key, force_open=force_open))


class TestTheApproverTier:
    @pytest.mark.parametrize('threshold', [0, 0.0, -0.0])
    def test_zero_switches_it_off(self, threshold):
        assert _tier(threshold) is None and _tier(threshold, force_open=True) is None

    @pytest.mark.parametrize('threshold, asks', [(100, True), (100.5, True), (1009.99, True), (1010, False), (5000, False)])
    def test_a_usable_threshold_above_zero_works_as_before(self, threshold, asks):
        refused = _tier(threshold)
        assert (refused is not None and 'approver key is required' in refused) if asks else refused is None
        assert _tier(threshold, key='K', configured='K') is None

    @pytest.mark.parametrize('threshold', [NAN, INF, -INF, True, False, '5000', '0', '', '5,000', None, [5000],
                                           10 ** 400],
                             ids=lambda value: repr(value)[:12])
    def test_a_value_that_is_no_amount_refuses_every_opening_with_or_without_a_key(self, threshold):
        assert _tier(threshold) == TIER_REFUSAL
        assert _tier(threshold, key='K', configured='K') == TIER_REFUSAL
        assert _tier(threshold, held=500, action='SELL', force_open=True) == TIER_REFUSAL    # the opening half of a flip

    @pytest.mark.parametrize('threshold', [NAN, INF, -INF, True, False, '5000', '', None, 100, -5000,
                                           10 ** 400, -(10 ** 400)], ids=lambda value: repr(value)[:12])
    @pytest.mark.parametrize('held, action', [(500, 'SELL'), (-500, 'BUY')])
    def test_an_exit_is_never_asked_whatever_the_threshold_is(self, threshold, held, action):
        """The exit exemption stands BEFORE the refusal of a value that is no amount: a close
        never needs the tier. And nothing before the exemption raises - not for a whole number
        no float can hold either (``math.isfinite(-(10 ** 400))`` raises OverflowError)."""
        assert _tier(threshold, held=held, action=action) is None

    def test_a_negative_threshold_at_this_point_is_still_read_as_off(self):
        """NOT the owner's decision ("0 is the only off"): today's reading, kept at this one
        point because tests/test_tier_wiring.py::test_a_threshold_of_zero_or_less_is_the_tier_
        switched_off[-1.0] requires it and was not given to this unit to revise - handed back
        ('decision needed: 15, the negative threshold at the tier'). A service STARTED with a
        negative threshold sends no opening all the same: the value is a finding."""
        assert _tier(-1.0) is None and _tier(-5000) is None and _tier(-(10 ** 400)) is None
        assert held_findings(False, -1.0) == (Finding(NOT_AN_AMOUNT, TIER),)

    def test_a_text_threshold_no_longer_ends_the_start(self, site):
        """``Trader.connect()`` compared it with 0 and raised; the tier's start-up diagnostics
        now run only for a threshold that is one. (The start itself, to a service that serves
        exits: tests/test_exits_with_a_trader_yaml_that_is_not_understood.py, state TEXT.)"""
        source = inspect.getsource(Trader.connect)
        assert 'if self.approver_required_above_usd > 0' not in source
        assert '_tier_threshold = usable_threshold(self.approver_required_above_usd)' in source
        assert start(site({TIER: 'five thousand'})).opening_config_error() is not None


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The placement chokepoint: a non-exit token is refused, an exit token is never asked
# ═════════════════════════════════════════════════════════════════════════════════════════════

@pytest.fixture
def misread(tmp_path):
    """A coordinated trader (the real executioner and sink, holding 100) with a finding."""
    trader = _coordinated_trader(tmp_path)
    trader._config_findings = (Finding(UNREAD, 'require_proposal_aproval'),)
    yield trader
    _close_coordinated(trader)


class TestAtThePlacementChokepoint:
    @pytest.mark.asyncio
    async def test_an_opening_token_is_refused_at_the_sink_itself_whatever_reason_it_states(self, misread):
        """A token minted with a complete passing record never met ``Trader.margin_checks``."""
        sentence = misread.opening_config_error()
        assert sentence is not None
        for reason in _REASONS:
            for contract, order in _opening_orders(misread.ib_account):
                sent, error = await _spend(misread, mint_approved_order(
                    contract, order, is_exit=False, checks=dict(_REAL_RECORD), exit_reason=reason))
                assert sent == [] and type(error) is ValueError and str(error) == sentence, reason
        assert misread.placed == []
        misread._config_findings = ()
        contract, order = _opening_orders(misread.ib_account)[0]
        sent, error = await _spend(misread, mint_approved_order(
            contract, order, is_exit=False, checks=dict(_REAL_RECORD), exit_reason=ExitReason.POSITION_CLASSIFIED))
        assert error is None and [t.order for t in sent] == [order]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('reason', [ExitReason.POSITION_CLASSIFIED, ExitReason.VALIDATED_STANDALONE,
                                        ExitReason.PROTECTIVE_CHILD])
    async def test_an_exit_token_is_never_asked(self, misread, reason):
        asked = []
        real = misread.opening_config_error
        misread.opening_config_error = lambda: asked.append(1) or real()
        order = new_market_order('SELL', 37.5, account=misread.ib_account, tif='DAY', orderRef='global')
        sent, error = await _spend(misread, mint_approved_order(_stock(), order, is_exit=True, exit_reason=reason))
        assert error is None and [float(t.order.totalQuantity) for t in sent] == [37.5]
        assert asked == []


# ═════════════════════════════════════════════════════════════════════════════════════════════
# Who is told (rule 6): status, verify, the CLI's one line
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestWhoIsTold:
    def test_status_carries_the_sentences_and_no_key_when_there_is_none(self):
        """(On a started service: tests/test_exits_with_a_trader_yaml_that_is_not_understood.py.)"""
        source = inspect.getsource(Trader.status)
        assert "status['config_findings'] = [finding.sentence for finding in _findings]" in source
        assert re.search(r"if _findings:\n\s+status\['config_findings'\]", source)

    def test_verify_has_a_failing_row_that_says_the_stack_cannot_open(self, monkeypatch, tmp_path):
        from test_gateway_recovery_cli import _checks
        sentences = ["key 'require_proposal_aproval' is read by no component", "'approver_required_above_usd' is not an amount"]
        checks = _checks(monkeypatch, tmp_path, {'ib_connected': True, 'ib_upstream_connected': True,
                                                 'config_findings': sentences})
        rows = [row for row in checks if row['check'] == 'configuration']
        assert len(rows) == 1 and rows[0]['status'] == 'FAIL'
        assert 'cannot open' in rows[0]['detail'] and all(sentence in rows[0]['detail'] for sentence in sentences)

    def test_verify_has_no_such_row_for_a_service_that_states_none(self, monkeypatch, tmp_path):
        from test_gateway_recovery_cli import _checks
        checks = _checks(monkeypatch, tmp_path, {'ib_connected': True, 'ib_upstream_connected': True})
        assert [row for row in checks if row['check'] == 'configuration'] == []

    def test_the_cli_says_one_line_on_stderr_once_and_carries_on(self, monkeypatch, capsys):
        ran = []
        monkeypatch.setattr(mmr_cli, '_dispatch', lambda mmr, args: ran.append(args.command) or True)
        mmr = SimpleNamespace(_container=SimpleNamespace(findings=(Finding(UNREAD, 'require_proposal_aproval'),)),
                              numeric_symbol_guard=False)
        args = SimpleNamespace(command='status', json=False)
        assert mmr_cli.dispatch(mmr, args) is True and mmr_cli.dispatch(mmr, args) is True
        out, err = capsys.readouterr()
        assert ran == ['status', 'status']                       # the command ran, both times
        assert err.count('warning: trader.yaml is not understood (1 finding(s))') == 1 and len(err.splitlines()) == 1
        assert "key 'require_proposal_aproval' is read by no component" in err and out == ''

    def test_the_cli_says_nothing_for_a_file_it_understands_or_a_client_with_no_container(self, monkeypatch, capsys):
        monkeypatch.setattr(mmr_cli, '_dispatch', lambda mmr, args: True)
        args = SimpleNamespace(command='status', json=False)
        for mmr in (SimpleNamespace(_container=SimpleNamespace(findings=()), numeric_symbol_guard=False),
                    SimpleNamespace(numeric_symbol_guard=False), None):
            assert mmr_cli.dispatch(mmr, args) is True
        assert capsys.readouterr().err == ''
        assert math.isnan(NAN)
