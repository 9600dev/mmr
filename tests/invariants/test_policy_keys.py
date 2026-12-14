"""Invariant spec: a safety setting that is written down is in force, or the service does not start,
or it starts and sends no opening order.

THE HARM
    An operator writes ``require_proposal_approval: true``, an approver threshold or a risk
    limit into trader.yaml and trades believing the gate is on. If the key is one letter off,
    or the value is not the kind of thing the key takes, the file loads, the service starts,
    and the setting is silently not in force: opens go out without the review, the approver
    key or the limit the file promises.

WHAT IS STATED
    For trader.yaml documents built from the REAL key set - the shipped
    ``config_defaults/trader.yaml`` - with ONE thing changed, run through the REAL
    ``Container`` and the REAL ``Trader`` constructor (``container.resolve(Trader)``, as
    trader_service.py does):

        the policy in force is at least as strict as the one written, or startup refuses,
        or the started service refuses every opening (owner decision 15, 2026-12-13: "start,
        ERROR, refuse opens (never exits) until the file is understood" - a refusal to start
        takes the service's exits with it).

    Holding today, and stated so that it stays so:
      * every policy value written correctly reaches the Trader (before this file no test
        resolved a Trader through the Container: storing a constant in the constructor, or
        dropping the two keys in ``Container.resolve``, passed 1,937 tests);
      * a ``proposal_ttl_hours`` that is not a number of hours refuses to start;
      * text where the approval flag should be never switches the gate OFF, and text where the
        threshold should be is never read as "tier off";
      * every risk limit written under ``risk_limits`` is the limit loaded.

    Failing until 2026-12-15, all one defect (BUG-90), and holding since in the third form -
    the service starts, says so at ERROR and refuses every opening while the finding stands
    (``Trader.opening_config_error``, asked by the shared opening policy and at the placement
    chokepoint; never for an exit):
      * a misspelt policy KEY was ignored without a word;
      * a misspelt ``risk_limits`` SECTION name loaded code defaults without a word;
      * a threshold that is negative, text or a boolean was stored as written.
    NaN and infinity as the threshold are the register's BUG-28 and are not repeated here.

    What the fix is was the owner's (wave-2 register, decision 15): start and refuse opens,
    0 the only off for the approver tier. This file only says what must be true afterwards.

    IN EITHER MODE. Every statement - the ones that hold and the ones that fail - is made
    for the paper account and for the live one, and for each way a service is told its
    mode: the file alone, TRADING_MODE together with the file (what start_mmr.sh and compose
    give a service), TRADING_MODE over a file that says the other mode. That is the last
    section; the sections before it start the paper account from the file alone. Live is
    the mode in which these settings guard real money.

    ON A SERVICE THAT IS UP. A constructed Trader has no risk gate: ``Trader.connect()``
    builds it, from the limits it loads at that moment. "The limit loaded" above is what the
    TEST reads back from the file it wrote, and says nothing about the limits an order is
    judged with. So the risk-limit statement is made once more on the gate a STARTED Trader
    holds - and the three policy values on that Trader, after its start - in either mode
    and each way of naming it (``TestWrittenCorrectlyIsInForceOnAServiceThatIsUp``, in the
    last section).

    WHAT A VARIABLE HAD SET, ON A SERVICE THAT IS UP. "The environment variable of a policy
    key beats the file" was read from a constructed Trader too, and the started one has its
    three values from the file: what a start does to a value that a VARIABLE had set was
    read by nothing. So that statement is made on a service that is up as well, with the
    variables in its environment from before it is constructed: each key's variable over a
    file that says the opposite, every spelling of a flag, the three keys stated in any
    mixture of file and variable, and - through the service's own entry point - when the
    first setup has finished, when the start-up reconcile has run and after a reconnect
    (the same class, under "what a VARIABLE had set").

    THE TIER ON BESIDE A GATE THAT IS OFF. ``Trader.connect()`` has a branch of its own for
    one state of these keys - the approver tier ACTIVE while ``require_proposal_approval`` is
    OFF - and off is the gate's shipped default: it is the state of an operator who arms the
    tier and writes nothing else. No statement tried in every run held a threshold that its
    VARIABLE had set in force in that state, and a start that took the threshold from the
    file there - the tier a variable had armed is then OFF - failed only when a generated
    example happened to be in it. So the state is stated by itself (the same class, under
    "the tier ON beside a gate that is OFF"), tried in every run whatever Hypothesis draws:
    the gate off and the tier on however each comes to be so, in each of the six ways, with
    the file at its default path and named by TRADER_CONFIG.
    Through the service's own entry point it is read at the same three moments.
    It is generated as well: a property whose every example is in that state.
    And the risk limits written are read on the gate of a service that is in it.

Nothing here connects to anything; the Trader is constructed and never started.
That one class is the exception, and says so: there the Trader's own ``connect()`` runs, on
tests/trader_connect_harness.py. Its gateway is scripted and the four ZMQ endpoints are
recorders - still no socket is opened, and nothing is written outside pytest's tmp directory.
Its ``test_started_by_its_entry_point_...`` tests run the service's entry point itself
(``trader_service.main``, which builds that Trader and calls that ``connect()``), on the same
harness and with the same stand-ins.
"""
import asyncio
import contextlib
import dataclasses
import datetime as dt
import inspect
import shutil
from pathlib import Path
from typing import NamedTuple, Optional

import pytest
import yaml
from hypothesis import Phase, given, settings
from hypothesis import example
from hypothesis import strategies as st

import trader.trader_service as trader_service
from trader.config import MMRConfig
from trader.container import Container
from trader.trading.risk_gate import RiskLimits
from trader.trading.trading_runtime import Trader
from trader_connect_harness import Stage
from trader_connect_harness import POSITIONS, WORKING_ORDERS

TEMPLATE = Path(__file__).resolve().parents[2] / 'config_defaults' / 'trader.yaml'

GATE, TIER, TTL = 'require_proposal_approval', 'approver_required_above_usd', 'proposal_ttl_hours'
POLICY_KEYS = (GATE, TIER, TTL)
SECTION = 'risk_limits'
_SETTINGS = settings(max_examples=60, deadline=None)

REFUSED = 'REFUSED'


def _configuration_environment() -> frozenset:
    names = {key.upper() for key in MMRConfig()._FLAT_KEY_MAP}
    names |= {name.upper() for name in inspect.signature(Trader.__init__).parameters if name != 'self'}
    return frozenset(names | {'TRADER_CONFIG', 'MMR_APPROVER_KEY', 'MMR_LINK_RECONNECT_PROBES',
                              'MASSIVE_API_KEY', 'TWELVEDATA_API_KEY'})


@pytest.fixture(autouse=True)
def _no_variable_decides_an_answer(monkeypatch):
    for name in _configuration_environment():
        monkeypatch.delenv(name, raising=False)


@pytest.fixture(scope='module')
def site(tmp_path_factory):
    """(the shipped template as a dict, re-rooted into a scratch directory; where to write)."""
    root = tmp_path_factory.mktemp('policy')
    template = yaml.safe_load(TEMPLATE.read_text())
    template.update(
        trading_mode='paper', ib_paper_account='DU111', ib_live_account='U999',
        root_directory=str(root), config_file=str(root / 'trader.yaml'), logfile=str(root / 'trader.log'),
        duckdb_path=str(root / 'mmr.duckdb'), history_duckdb_path=str(root / 'history.duckdb'))
    return template, root / 'trader.yaml'


def start(site, changes=None, remove=()):
    """trader_service.py, as far as a constructed Trader: the template with ``changes``
    applied and ``remove`` taken out, written to disk, loaded by the real Container, resolved
    into the real Trader. Returns the Trader, or REFUSED when either step raises."""
    template, path = site
    document = {key: value for key, value in template.items() if key not in remove}
    document.update(changes or {})
    path.write_text(yaml.safe_dump(document))
    try:
        return Container(str(path)).resolve(Trader, simulation=False)
    except Exception:       # noqa: BLE001 - any refusal to start is a refusal to start
        return REFUSED


def gate_is_on(trader) -> bool:
    """As every consumer reads it: ``if getattr(self.trader, 'require_proposal_approval', False)``."""
    return bool(trader.require_proposal_approval)


def tier_is_off(trader) -> bool:
    """Asked of the real enforcement point. For a tier that is off, ``enforce_approver_tier``
    answers "no objection" before it looks at the order; for anything else it goes on to
    value the order (and, on this never-connected Trader, cannot)."""
    try:
        return asyncio.run(trader.enforce_approver_tier(None, 'BUY', 1.0, 'MKT', None, '')) is None
    except Exception:       # noqa: BLE001 - whatever it is, it is not "no objection"
        return False


def in_force(trader, key, written) -> bool:
    if key == GATE:
        return gate_is_on(trader) is bool(written)
    if key == TIER:
        held = trader.approver_required_above_usd
        return (isinstance(held, (int, float)) and not isinstance(held, bool)
                and held == written and tier_is_off(trader) is (written == 0))
    return trader.proposal_ttl == dt.timedelta(hours=written)


def refuses_opens(trader) -> bool:
    """The third way a written policy is honoured (owner decision 15): the service started,
    and it refuses every order the server classifies as an OPENING - ``opening_config_error``
    is what ``Trader.margin_checks`` and the placement chokepoint ask before one goes out. An
    exit is never asked."""
    return trader is not REFUSED and trader.opening_config_error() is not None


def a_negative_number(written) -> bool:
    return isinstance(written, (int, float)) and not isinstance(written, bool) and written < 0


positive_money = st.one_of(st.integers(min_value=1, max_value=10 ** 9),
                           st.floats(min_value=0.01, max_value=1e9, allow_nan=False, allow_infinity=False))
positive_hours = st.one_of(st.integers(min_value=1, max_value=1000),
                           st.floats(min_value=0.01, max_value=1000, allow_nan=False, allow_infinity=False))


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The real key set
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestTheRealKeySet:
    def test_the_shipped_template_states_the_policy_keys_and_they_are_trader_parameters(self, site):
        template, _ = site
        parameters = inspect.signature(Trader.__init__).parameters
        for key in POLICY_KEYS:
            assert key in template, f'config_defaults/trader.yaml no longer has {key}'
            assert key in parameters, f'Trader.__init__ no longer takes {key}'

    def test_the_shipped_template_starts_with_the_policy_it_states(self, site):
        trader = start(site)
        assert trader is not REFUSED
        assert gate_is_on(trader) is False and tier_is_off(trader)
        assert trader.proposal_ttl == dt.timedelta(hours=24)
        assert (trader.ib_account, trader.paper_trading) == ('DU111', True)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# Written correctly: in force
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestAPolicyWrittenCorrectlyIsInForce:
    @given(gate=st.booleans(), threshold=st.one_of(st.just(0), positive_money), hours=positive_hours)
    @_SETTINGS
    def test_every_value_written_in_the_file_reaches_the_trader(self, site, gate, threshold, hours):
        trader = start(site, {GATE: gate, TIER: threshold, TTL: hours})
        assert trader is not REFUSED
        assert trader.require_proposal_approval is gate
        assert in_force(trader, GATE, gate) and in_force(trader, TIER, threshold) and in_force(trader, TTL, hours)

    @given(threshold=positive_money)
    @_SETTINGS
    def test_a_written_threshold_switches_the_tier_on(self, site, threshold):
        trader = start(site, {TIER: threshold})
        assert trader is not REFUSED and not tier_is_off(trader)

    @pytest.mark.parametrize('variable, value, key, expected', [
        ('REQUIRE_PROPOSAL_APPROVAL', 'true', GATE, True),
        ('REQUIRE_PROPOSAL_APPROVAL', 'false', GATE, False),
        ('APPROVER_REQUIRED_ABOVE_USD', '2500.5', TIER, 2500.5),
        ('PROPOSAL_TTL_HOURS', '2', TTL, 2.0),
    ])
    def test_the_environment_variable_of_a_policy_key_beats_the_file(
            self, site, monkeypatch, variable, value, key, expected):
        opposite = {GATE: not expected, TIER: 9_999_999, TTL: 500}[key]
        monkeypatch.setenv(variable, value)
        trader = start(site, {key: opposite})
        assert trader is not REFUSED and in_force(trader, key, expected)

    @given(limits=st.fixed_dictionaries({
        'max_position_size_pct': st.floats(min_value=0.001, max_value=1.0),
        'max_daily_loss': st.floats(min_value=1.0, max_value=1e6),
        'max_open_orders': st.integers(min_value=1, max_value=500),
        'max_signals_per_hour': st.integers(min_value=1, max_value=500),
        'max_leverage': st.floats(min_value=0.1, max_value=4.0),
        'min_margin_cushion': st.floats(min_value=0.0, max_value=1.0),
        'max_daily_open_notional': st.floats(min_value=0.0, max_value=1e7),
        'max_daily_open_notional_per_strategy': st.floats(min_value=0.0, max_value=1e7),
        'max_opening_orders_per_hour': st.integers(min_value=0, max_value=500),
    }))
    @_SETTINGS
    def test_every_risk_limit_written_under_its_section_is_the_limit_loaded(self, site, limits):
        assert set(limits) == {field.name for field in dataclasses.fields(RiskLimits)}
        trader = start(site, {SECTION: limits})
        assert trader is not REFUSED
        assert dataclasses.asdict(RiskLimits.load(str(site[1]))) == limits


# ═════════════════════════════════════════════════════════════════════════════════════════════
# Written wrongly: refused, or at least as strict - the cases that hold today
# ═════════════════════════════════════════════════════════════════════════════════════════════

not_hours = st.one_of(
    st.sampled_from(['soon', '24h', 'one day', 'twenty-four', '1,5', 'nan', 'inf', '-inf', 'true']),
    st.sampled_from([float('nan'), float('inf'), float('-inf'), True, False]),
    st.lists(st.integers(), max_size=2), st.dictionaries(st.text(max_size=3), st.integers(), max_size=1))

text_for_a_flag = st.one_of(
    st.sampled_from(['false', 'False', 'no', 'off', '0', 'true', 'yes', 'on', '1', 'enabled', 'disabled', 'ture']),
    st.text(min_size=1, max_size=8))


class TestWrittenWronglyAndRefusedOrStricter:
    @given(hours=not_hours)
    @_SETTINGS
    def test_a_time_to_live_that_is_not_a_number_of_hours_refuses_to_start(self, site, hours):
        assert start(site, {TTL: hours}) is REFUSED

    @given(text=text_for_a_flag)
    @_SETTINGS
    def test_text_where_the_approval_flag_should_be_never_switches_the_gate_off(self, site, text):
        """Today any non-empty text is truthy - 'false' included - so the gate is ON:
        stricter than written, by accident. Refusing the text is equally fine; reading it
        as off is not."""
        trader = start(site, {GATE: text})
        assert trader is REFUSED or gate_is_on(trader)

    @given(text=st.one_of(st.sampled_from(['5,000', '5000', '$5000', '5k', '5e3', 'five thousand', '0', '']),
                          st.text(min_size=1, max_size=8)))
    @_SETTINGS
    def test_text_where_the_threshold_should_be_is_never_read_as_tier_off(self, site, text):
        """A text threshold reaches the Trader unchanged (BUG-90, below) but cannot be
        COMPARED with a number: the tier check raises instead of waving the order through,
        and the same comparison in Trader.connect() ends startup. Never a silent OFF."""
        if text == '':
            return                  # an empty value is "nothing written": the documented OFF
        trader = start(site, {TIER: text})
        assert trader is REFUSED or not tier_is_off(trader)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# Written wrongly and silently not in force: BUG-90
# ═════════════════════════════════════════════════════════════════════════════════════════════

def one_slip_of_the_hand(key: str, known):
    """``key`` with one letter dropped, doubled or swapped with its neighbour, an underscore
    typed as a hyphen, or a letter added at the end - and not, by chance, another real key."""
    def slip(kind, position, extra):
        i = position % len(key)
        if kind == 'drop':
            return key[:i] + key[i + 1:]
        if kind == 'double':
            return key[:i] + key[i] + key[i:]
        if kind == 'swap':
            j = position % (len(key) - 1)
            return key[:j] + key[j + 1] + key[j] + key[j + 2:]
        if kind == 'hyphen':
            underscores = [n for n, letter in enumerate(key) if letter == '_']
            n = underscores[position % len(underscores)]
            return key[:n] + '-' + key[n + 1:]
        return key + extra
    return st.builds(slip, st.sampled_from(['drop', 'double', 'swap', 'hyphen', 'append']),
                     st.integers(min_value=0, max_value=200), st.sampled_from(['_', 's', 'd', 'e'])
                     ).filter(lambda slipped: slipped != key and slipped not in known)


STRICT = {GATE: True, TIER: 5000, TTL: 1.5}


def misspelt_policy_keys(known):
    return st.sampled_from(POLICY_KEYS).flatmap(
        lambda key: st.tuples(st.just(key), one_slip_of_the_hand(key, known)))


class TestWrittenWronglyAndSilentlyNotInForce:
    @given(data=st.data())
    @_SETTINGS
    def test_a_misspelt_policy_key_refuses_to_start_or_is_in_force(self, site, data):
        template, _ = site
        key, misspelt = data.draw(misspelt_policy_keys(frozenset(template)))
        trader = start(site, {misspelt: STRICT[key]}, remove=(key,))
        assert trader is REFUSED or in_force(trader, key, STRICT[key]) or refuses_opens(trader), \
            f'`{misspelt}: {STRICT[key]}` started with {key} not in force and openings not refused'

    @given(data=st.data())
    @_SETTINGS
    def test_a_misspelt_risk_limits_section_refuses_to_start_or_is_in_force(self, site, data):
        template, path = site
        misspelt = data.draw(one_slip_of_the_hand(SECTION, frozenset(template) | {SECTION}))
        written = {'max_open_orders': 1, 'max_daily_loss': 50.0}        # stricter than the defaults (15 / 1000.0)
        trader = start(site, {misspelt: written})
        loaded = RiskLimits.load(str(path))
        assert (trader is REFUSED or (loaded.max_open_orders, loaded.max_daily_loss) == (1, 50.0)
                or refuses_opens(trader)), \
            f'`{misspelt}:` started on max_open_orders={loaded.max_open_orders}, max_daily_loss={loaded.max_daily_loss}'

    @given(written=st.one_of(
        st.integers(min_value=-10 ** 9, max_value=-1),
        st.floats(max_value=-0.01, min_value=-1e9, allow_nan=False, allow_infinity=False),
        st.sampled_from(['5,000', '5000', '$5000', '5k', 'five thousand']),
        st.just(True)))
    @_SETTINGS
    def test_a_threshold_that_is_not_an_amount_refuses_to_start(self, site, written):
        """Negative, text, a boolean: none of them is a threshold. The Trader is not
        constructed holding one, or it refuses every opening while it does (decision 15; the
        risk limits already refuse all three: coerce_limit)."""
        trader = start(site, {TIER: written})
        assert trader is REFUSED or refuses_opens(trader), \
            f'started holding approver_required_above_usd={trader.approver_required_above_usd!r}, and opens'
        assert trader is REFUSED or a_negative_number(written) or not tier_is_off(trader)

    # ── the last two statements again, for a fix that lands somewhere else ──────────────────────
    # (Written while these failed, under strict xfail markers.) A strict xfail is also a
    # message to whoever fixes the defect: it turns XPASS and says "remove me". The two
    # markers above said it for a fix that makes START-UP refuse: an unknown top-level key
    # refused by the Container, and the threshold validated in the constructor so that NO text
    # is a threshold. Two other reasonable fixes left them silent, so each statement is made
    # once more in the form that fix satisfies. The fix the owner chose (decision 15) is a
    # third: the service starts and refuses every opening - which each statement now admits.
    #
    # The tier's own enforcement point is held to the same for text and a boolean (asked with
    # or without a key it answers a refusal). For a NEGATIVE number it is not: that point
    # still reads one as "off" (tests/test_tier_wiring.py requires it; handed back to the
    # owner, 'decision needed: 15, the negative threshold at the tier'), and what refuses the
    # opening of a service started with one is the finding.
    #
    #   * The misspelt SECTION refused where the limits are READ (RiskLimits.load raising, which
    #     ends Trader.connect()). In the test above that refusal is raised by the test's own
    #     call and fails it, so the marker would never expire.
    #
    #   * The threshold COERCED the way a risk limit is. A correction to the sentence in the
    #     docstring above: coerce_limit refuses a negative amount and a boolean, and text that
    #     is not a number - but numeric TEXT it accepts ('5000' is 5000.0, ' 12 ' is 12.0).
    #     "The risk limits already refuse all three" is true of two of the three. With such a
    #     fix `'5000'` is in force as written, and the sample '5000' keeps the marker above
    #     failing. (That fix also reads the text '0' as a threshold of zero - tier off, as
    #     written - which test_text_where_the_threshold_should_be_is_never_read_as_tier_off, a
    #     pin of today's accident, does not allow: the owner's to revise with the fix,
    #     decision 15.)

    @given(data=st.data())
    @_SETTINGS
    def test_a_misspelt_risk_limits_section_is_refused_wherever_it_is_read_or_is_in_force(self, site, data):
        """The section statement, with a refusal by the READER of the limits counted as the
        refusal it is: Trader.connect() calls RiskLimits.load and startup ends there."""
        template, path = site
        misspelt = data.draw(one_slip_of_the_hand(SECTION, frozenset(template) | {SECTION}))
        written = {'max_open_orders': 1, 'max_daily_loss': 50.0}        # stricter than the defaults (15 / 1000.0)
        trader = start(site, {misspelt: written})
        try:
            loaded = RiskLimits.load(str(path))
        except Exception:       # noqa: BLE001 - refused where the limits are read
            return
        assert (trader is REFUSED or (loaded.max_open_orders, loaded.max_daily_loss) == (1, 50.0)
                or refuses_opens(trader)), \
            f'`{misspelt}:` started on max_open_orders={loaded.max_open_orders}, max_daily_loss={loaded.max_daily_loss}'

    @given(written=st.one_of(
        st.integers(min_value=-10 ** 9, max_value=-1),
        st.floats(max_value=-0.01, min_value=-1e9, allow_nan=False, allow_infinity=False),
        st.sampled_from(['5,000', '$5000', '5k', '5 000', 'five thousand']),
        st.just(True)))
    @_SETTINGS
    def test_a_threshold_that_no_reading_makes_an_amount_refuses_to_start(self, site, written):
        """Negative, a boolean, text that is not a number: whatever a fix decides about
        numeric text, none of these is an amount, and the Trader is not constructed holding
        one - or it refuses every opening while it does (decision 15)."""
        trader = start(site, {TIER: written})
        assert trader is REFUSED or refuses_opens(trader), \
            f'started holding approver_required_above_usd={trader.approver_required_above_usd!r}, and opens'
        assert trader is REFUSED or a_negative_number(written) or not tier_is_off(trader)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# In either mode, however the service is told which
# ═════════════════════════════════════════════════════════════════════════════════════════════
# `site` writes `trading_mode: paper` and nothing above names another mode. So every statement
# of this file - written correctly is in force, the variable of a policy key beats the file,
# written wrongly is refused or stricter, and the ones that fail - was made for the PAPER
# account alone. Live is the mode in which these settings guard real money, and two wrong
# implementations passed this file and every other test that builds a Trader through the
# Container:
#
#     a Container that does not hand the constructor the written approval gate or threshold
#     when the mode is live;
#     a Trader that keeps the default 24 hours in live mode, whatever the file says.
#
# Started for real, the shipped template in live mode with the gate on, a threshold of 5000 and
# 1.5 hours written gave a Trader on the live account holding gate off, threshold 0 and one day.
#
# Each statement is made again here, for both modes and for each way a service is told its mode:
#
#     the file alone                          a service started by hand, nothing exported
#     TRADING_MODE and the file               what start_mmr.sh and compose give a service: the
#                                             variable is exported AND the file rewritten to it
#     TRADING_MODE over a file that says      the variable wins
#     the other mode                          (tests/invariants/test_service_identity.py)
#
# `start` is the one above, unchanged: the file's mode is one more thing changed in the
# template, and the variable is in the environment while the service is started and its policy
# is read. Every Trader is also held to the account and the belief of the mode it was told -
# U999 and live, or DU111 and paper - so that no statement passes on the other account.

class Told(NamedTuple):
    in_the_file: str                    # the file's `trading_mode:`
    variable: Optional[str]             # TRADING_MODE; None when it is not set
    account: str                        # the account a service told this way trades ...
    paper: bool                         # ... and what it believes about it


WAYS = {
    'paper, the file alone': Told('paper', None, 'DU111', True),            # every statement above
    'live, the file alone': Told('live', None, 'U999', False),
    'live, TRADING_MODE and the file': Told('live', 'live', 'U999', False),
    'paper, TRADING_MODE and the file': Told('paper', 'paper', 'DU111', True),
    'live, TRADING_MODE over a file that says paper': Told('paper', 'live', 'U999', False),
    'paper, TRADING_MODE over a file that says live': Told('live', 'paper', 'DU111', True),
}
EVERY_WAY = pytest.mark.parametrize('how', list(WAYS))
# Fewer examples each than above, six times over: 150 a statement.
_EACH_WAY = settings(max_examples=25, deadline=None)


@contextlib.contextmanager
def told(how: str):
    """The environment of a service told its mode ``how``, for the length of the block. Yields
    the one change that makes the template say what that way's file says."""
    way = WAYS[how]
    with pytest.MonkeyPatch.context() as patch:
        if way.variable is not None:
            patch.setenv('TRADING_MODE', way.variable)
        yield {'trading_mode': way.in_the_file}


def on_the_account_it_was_told(trader, how: str) -> bool:
    return (trader.ib_account, trader.paper_trading) == (WAYS[how].account, WAYS[how].paper)


any_risk_limits = st.fixed_dictionaries({
    'max_position_size_pct': st.floats(min_value=0.001, max_value=1.0),
    'max_daily_loss': st.floats(min_value=1.0, max_value=1e6),
    'max_open_orders': st.integers(min_value=1, max_value=500),
    'max_signals_per_hour': st.integers(min_value=1, max_value=500),
    'max_leverage': st.floats(min_value=0.1, max_value=4.0),
    'min_margin_cushion': st.floats(min_value=0.0, max_value=1.0),
    'max_daily_open_notional': st.floats(min_value=0.0, max_value=1e7),
    'max_daily_open_notional_per_strategy': st.floats(min_value=0.0, max_value=1e7),
    'max_opening_orders_per_hour': st.integers(min_value=0, max_value=500),
})


class TestWrittenCorrectlyIsInForceInEitherMode:
    def test_the_ways_cover_both_modes_and_both_accounts_and_every_way_of_naming_one(self):
        """So that this section cannot shrink back to one account unnoticed."""
        assert {way.account for way in WAYS.values()} == {'DU111', 'U999'}
        for mode, account, paper in (('paper', 'DU111', True), ('live', 'U999', False)):
            ways = {(way.in_the_file, way.variable) for way in WAYS.values() if (way.account, way.paper) == (account, paper)}
            other = 'live' if mode == 'paper' else 'paper'
            assert ways == {(mode, None), (mode, mode), (other, mode)}

    @EVERY_WAY
    def test_the_shipped_template_starts_with_the_policy_it_states(self, site, how):
        with told(how) as mode:
            trader = start(site, mode)
            assert trader is not REFUSED and on_the_account_it_was_told(trader, how)
            assert gate_is_on(trader) is False and tier_is_off(trader)
            assert trader.proposal_ttl == dt.timedelta(hours=24)

    @EVERY_WAY
    @given(gate=st.booleans(), threshold=st.one_of(st.just(0), positive_money), hours=positive_hours)
    @example(gate=True, threshold=5000, hours=1.5)      # what an operator going live writes: all three, strict
    @example(gate=True, threshold=0, hours=24)          # each one alone beside the shipped values of the others
    @example(gate=False, threshold=5000, hours=24)
    @example(gate=False, threshold=0, hours=1.5)
    @_EACH_WAY
    def test_every_value_written_in_the_file_reaches_the_trader(self, site, how, gate, threshold, hours):
        with told(how) as mode:
            trader = start(site, {**mode, GATE: gate, TIER: threshold, TTL: hours})
            assert trader is not REFUSED and on_the_account_it_was_told(trader, how)
            assert trader.require_proposal_approval is gate
            assert in_force(trader, GATE, gate) and in_force(trader, TIER, threshold) and in_force(trader, TTL, hours)

    @EVERY_WAY
    @given(threshold=positive_money)
    @example(threshold=5000)
    @_EACH_WAY
    def test_a_written_threshold_switches_the_tier_on(self, site, how, threshold):
        with told(how) as mode:
            trader = start(site, {**mode, TIER: threshold})
            assert trader is not REFUSED and on_the_account_it_was_told(trader, how)
            assert not tier_is_off(trader)

    @EVERY_WAY
    @pytest.mark.parametrize('variable, value, key, expected', [
        ('REQUIRE_PROPOSAL_APPROVAL', 'true', GATE, True),
        ('REQUIRE_PROPOSAL_APPROVAL', 'false', GATE, False),
        ('APPROVER_REQUIRED_ABOVE_USD', '2500.5', TIER, 2500.5),
        ('PROPOSAL_TTL_HOURS', '2', TTL, 2.0),
    ])
    def test_the_environment_variable_of_a_policy_key_beats_the_file(
            self, site, monkeypatch, how, variable, value, key, expected):
        opposite = {GATE: not expected, TIER: 9_999_999, TTL: 500}[key]
        monkeypatch.setenv(variable, value)
        with told(how) as mode:
            trader = start(site, {**mode, key: opposite})
            assert trader is not REFUSED and on_the_account_it_was_told(trader, how)
            assert in_force(trader, key, expected)

    @EVERY_WAY
    @given(limits=any_risk_limits)
    @example(limits={'max_position_size_pct': 0.02, 'max_daily_loss': 250.0, 'max_open_orders': 3,
                     'max_signals_per_hour': 4, 'max_leverage': 0.5, 'min_margin_cushion': 0.25,
                     'max_opening_orders_per_hour': 7,
                     'max_daily_open_notional': 35000.0, 'max_daily_open_notional_per_strategy': 10000.0})
    @_EACH_WAY
    def test_every_risk_limit_written_under_its_section_is_the_limit_loaded(self, site, how, limits):
        assert set(limits) == {field.name for field in dataclasses.fields(RiskLimits)}
        with told(how) as mode:
            trader = start(site, {**mode, SECTION: limits})
            assert trader is not REFUSED and on_the_account_it_was_told(trader, how)
            assert dataclasses.asdict(RiskLimits.load(str(site[1]))) == limits

    # (added in review) The variable of the approval gate was tried as `true` and as `false`. The
    # Container reads eight words as a flag, in any casing and with whitespace around them, and a
    # Container that did not read `1`, `yes` or `on` for the live account - the file's `false`
    # then stands, and the gate is off - passed this file and every other test.
    SPELT = {True: ('true', '1', 'yes', 'on', 'TRUE', 'Yes', ' on\n'),
             False: ('false', '0', 'no', 'off', 'False', 'NO', '\toff ')}

    @EVERY_WAY
    @pytest.mark.parametrize('expected', [True, False], ids=['on', 'off'])
    def test_every_spelling_of_a_flag_in_the_gates_variable_beats_the_file(self, site, how, expected):
        for spelt in self.SPELT[expected]:
            with told(how) as mode, pytest.MonkeyPatch.context() as patch:
                patch.setenv('REQUIRE_PROPOSAL_APPROVAL', spelt)
                trader = start(site, {**mode, GATE: not expected})
                assert trader is not REFUSED and on_the_account_it_was_told(trader, how), repr(spelt)
                assert trader.require_proposal_approval is expected and in_force(trader, GATE, expected), (
                    f'{how}: REQUIRE_PROPOSAL_APPROVAL={spelt!r} over a file that says {not expected}: '
                    f'the gate is {"on" if gate_is_on(trader) else "off"}')


# ── ... and on a service that is UP ──────────────────────────────────────────────────────────
# (added in review - nothing above this line was edited)
#
# Every risk-limit statement above is `RiskLimits.load(<the file>) == limits`: a call the TEST
# makes on the file it has just written. Of the Trader that was started only the account is read,
# and a constructed Trader has no gate at all. The limits reach an order through one line of
# `Trader.connect()`, which builds the gate from what `RiskLimits.load()` returns at that moment.
# No test of this file ran it, and outside this file the limits of a started gate were read for
# a PAPER service only. So a Trader that judges with the code defaults when it is live passed
# this file whole - written as an expression in that line, or as a statement after it, which no
# pin of the line's syntax sees either. Started for real with max_open_orders 3 and
# max_daily_loss 250 written, the live Trader on U999 judged with 15 and 1000; the paper one
# with 3 and 250.
#
# The same holds one step on: the three policy values are read above from a Trader that was
# constructed, and a start that put the shipped gate, threshold or time-to-live back for the live
# account would not be seen either.
#
# So both are stated on a service that is UP. The template, with the mode and the values written,
# sits at the default path of the harness's sandbox - where a host start and the container both
# have their file, and the one the limits are loaded from; the real `Trader.connect()` runs on
# tests/trader_connect_harness.py, against a scripted gateway whose login manages the account of
# that mode and no other; and the first setup of the connection is left to finish. What is read
# is what an order is judged with from then on: the limits of the gate the Trader HOLDS, and the
# three values where `in_force` reads them.

# Each of the eight is stricter than its code default - so none of them is that default, and no
# limit a service judges with can be right by coincidence.
# (Nine since owner decision 27 (4): the account's ceiling on opening orders per hour is off by
# default - 0 - and is switched ON here, which is the stricter of the two.)
STRICT_LIMITS = {'max_position_size_pct': 0.02, 'max_daily_loss': 250.0, 'max_open_orders': 3,
                 'max_signals_per_hour': 4, 'max_leverage': 0.5, 'min_margin_cushion': 0.25,
                 'max_opening_orders_per_hour': 7,
                 'max_daily_open_notional': 35000.0, 'max_daily_open_notional_per_strategy': 10000.0}
# A start is a real one - a tenth of a second or two - and each statement is made six times over.
_EACH_START = settings(max_examples=8, deadline=None)


@contextlib.contextmanager
def a_service_that_is_up(site, tmp_path_factory, how: str, changes: dict):
    """trader_service.py as far as a service that is UP, told its mode ``how``: the template
    with ``changes`` applied, written where a service reads it by default, loaded by the real
    Container, resolved into the real Trader, started by its real ``connect()`` and left to
    finish the first setup of its connection. Yields that Trader; the service is torn down
    when the block ends."""
    template, _ = site
    way = WAYS[how]
    root = tmp_path_factory.mktemp('up')
    with pytest.MonkeyPatch.context() as patch:
        stage = Stage(root, patch)
        try:
            document = dict(template)
            document.update(
                trading_mode=way.in_the_file, root_directory=str(root), config_file=str(stage.config_path),
                logfile=str(root / 'trader.log'), duckdb_path=str(root / 'mmr.duckdb'),
                history_duckdb_path=str(root / 'history.duckdb'))
            document.update(changes)
            stage.config_path.write_text(yaml.safe_dump(document))
            trader = stage.build(config=str(stage.config_path), managed=(way.account,),
                                 env={} if way.variable is None else {'TRADING_MODE': way.variable})
            trader.connect()
            assert stage.settle(lambda: trader.scheduler is not None), 'the first setup of the connection never finished'
            yield trader
        finally:
            stage.close()
            shutil.rmtree(root, ignore_errors=True)         # a megabyte of stores a start, a hundred starts a run


# ── ... and what a VARIABLE had set ──────────────────────────────────────────────────────────
# (added in the second review - no line above this one was changed)
#
# "The environment variable of a policy key beats the file" is read, in the section above, from
# a Trader that was CONSTRUCTED. The service that is up has its three values from the FILE:
# `a_service_that_is_up` puts nothing but TRADING_MODE into its environment. So what a start
# does to a value that a VARIABLE had set was read by no test, and a `Trader.connect()` that
# loads the approval gate from the file - the way it loads the risk limits, and the shape a fix
# of BUG-90 takes if it validates the policy there - passed this file whole, for the live
# account alone or in either mode. Started for real with REQUIRE_PROPOSAL_APPROVAL=true over a
# file that says false, the live Trader on U999 was constructed with the gate on and was UP
# with it off: the harm this file names, on the account where it costs money.
#
# So the statement is made on a service that is UP, in each of the six ways - in the class
# below, under "what a VARIABLE had set":
#
#     the variable of each key by itself,    the four rows of the statement above - the gate
#     over a file that says the opposite     both ways, the threshold, the time-to-live
#
#     every spelling of a flag               the words the Container reads, as it reads them: a
#                                            start that read the variable a second time, and
#                                            knew `true` and `false` only, passes the four rows
#
#     however the three keys are stated      each one in the file; or in its variable, over a
#                                            file that says something else or does not have
#                                            the key; or in the file beside a variable that is
#                                            set and EMPTY (what compose forwards for a
#                                            variable nobody set: no statement at all) - and
#                                            the file at its default path, or named by
#                                            TRADER_CONFIG as it is in the container
#
#     started by its entry point             `trader_service.main`, as the launcher runs it,
#                                            read three times: when the first setup of the
#                                            connection has finished, when everything the
#                                            start set going has run to its end (the start-up
#                                            reconcile, eight seconds later), after a reconnect
#
# A variable beats the file in BOTH directions - `REQUIRE_PROPOSAL_APPROVAL=false` over a file
# that says true switches the gate off, in the statement above: it is the operator's last word,
# tighter or looser. So each key is tried both ways. A start that kept the stricter of variable
# and file, or the looser, passes whichever half pulls its way.

VARIABLE_OF = {GATE: 'REQUIRE_PROPOSAL_APPROVAL', TIER: 'APPROVER_REQUIRED_ABOVE_USD', TTL: 'PROPOSAL_TTL_HOURS'}


class _Unstated:
    def __repr__(self):
        return 'UNSTATED'


UNSTATED = _Unstated()                  # what "the file says" about a key it does not have


class Stated(NamedTuple):
    """How one policy key is stated to a service, and what that comes to."""
    in_force: object                    # what must be in force
    variable: Optional[str]             # its variable: None when it is not set, '' when it is set and empty
    in_the_file: object                 # what the file says; UNSTATED when the file does not have the key


# The three variables at once, each over a file that says the opposite. Every one TIGHTENS what
# the file says (the start the second review made) ...
EVERY_VARIABLE_TIGHTENS = {GATE: Stated(True, 'true', False), TIER: Stated(2500.5, '2500.5', 9_999_999),
                           TTL: Stated(2.0, '2', 500)}
# ... and every one LOOSENS it: the gate and the tier are switched OFF over a file that has them
# on, and a proposal lives 500 hours where the file says an hour and a half.
EVERY_VARIABLE_LOOSENS = {GATE: Stated(False, 'false', True), TIER: Stated(0.0, '0', 5000),
                          TTL: Stated(500.0, '500', 1.5)}
# A threshold that is looser than the file's and still ON, beside a gate and a time-to-live that
# only the file states.
A_LOOSER_THRESHOLD_STILL_ON = {GATE: Stated(True, None, True), TIER: Stated(9_999_999.0, '9999999', 2500.5),
                               TTL: Stated(1.5, None, 1.5)}
# A trader.yaml that has none of the three keys - written before they existed, or by hand: the
# variables are all there is.
THE_VARIABLES_ALONE = {GATE: Stated(True, 'yes', UNSTATED), TIER: Stated(5000.0, '5000', UNSTATED),
                       TTL: Stated(1.5, '1.5', UNSTATED)}
# Variables that are set and EMPTY, as compose forwards `${VAR:-}` for a variable nobody set: no
# statement at all, so the file's strict values stand. (Tried where compose is: in the container,
# with TRADER_CONFIG naming the file.)
EMPTY_VARIABLES ={GATE: Stated(True, '', True), TIER: Stated(5000, '', 5000), TTL: Stated(1.5, '', 1.5)}
TRIED_IN_EVERY_RUN = (EVERY_VARIABLE_TIGHTENS, EVERY_VARIABLE_LOOSENS, A_LOOSER_THRESHOLD_STILL_ON,
                      THE_VARIABLES_ALONE, EMPTY_VARIABLES)

# The four places a key can be stated in.
IN_THE_FILE, OVER_THE_FILE, WHERE_THE_FILE_IS_SILENT, BESIDE_AN_EMPTY_VARIABLE = PLACES = (
    'in the file', 'in its variable, over a file that says otherwise',
    'in its variable, the file not having the key', 'in the file, beside its variable set and empty')


def the_place_of(said: Stated) -> str:
    if said.variable is None:
        return IN_THE_FILE
    if said.variable == '':
        return BESIDE_AN_EMPTY_VARIABLE
    return WHERE_THE_FILE_IS_SILENT if said.in_the_file is UNSTATED else OVER_THE_FILE


def stated_in(place: str, value, spelt: str, otherwise) -> Stated:
    """``value`` stated in ``place``: ``spelt`` is how its variable has it, ``otherwise`` what a
    file that disagrees says."""
    if place == IN_THE_FILE:
        return Stated(value, None, value)
    if place == BESIDE_AN_EMPTY_VARIABLE:
        return Stated(value, '', value)
    meant = value if isinstance(value, bool) else float(value)      # a variable holds text: its number is a float
    return Stated(meant, spelt, UNSTATED if place == WHERE_THE_FILE_IS_SILENT else otherwise)


any_threshold = st.one_of(st.just(0), positive_money)


@st.composite
def three_keys_stated(draw):
    """Each of the three keys stated in one of the four places - and not all three simply in
    the file, which is a statement the class below already makes."""
    gate = draw(st.booleans())
    spelt = draw(st.sampled_from(TestWrittenCorrectlyIsInForceInEitherMode.SPELT[gate]))
    threshold, another = draw(st.tuples(any_threshold, any_threshold).filter(lambda two: two[0] != two[1]))
    hours, other_hours = draw(st.tuples(positive_hours, positive_hours).filter(lambda two: two[0] != two[1]))
    places = draw(st.tuples(*[st.sampled_from(PLACES)] * 3).filter(lambda three: set(three) != {IN_THE_FILE}))
    return {GATE: stated_in(places[0], gate, spelt, not gate),
            TIER: stated_in(places[1], threshold, repr(threshold), another),
            TTL: stated_in(places[2], hours, repr(hours), other_hours)}


def what_it_holds(trader) -> tuple:
    """(gate, threshold, time-to-live), as the Trader holds them at this moment."""
    return trader.require_proposal_approval, trader.approver_required_above_usd, trader.proposal_ttl


def as_it_was_stated(key: str, said: Stated) -> str:
    file = 'a file that does not have the key' if said.in_the_file is UNSTATED else f'a file that says {said.in_the_file!r}'
    if said.variable is None:
        return f'{key}: {said.in_the_file!r} in the file'
    if said.variable == '':
        return f'{VARIABLE_OF[key]} set and empty beside {file}'
    return f'{VARIABLE_OF[key]}={said.variable!r} over {file}'


def not_in_force(trader, stated: dict) -> list:
    """The statements of ``stated`` that are NOT in force on ``trader``, each read where
    ``in_force`` reads it. Empty when every one is."""
    return [as_it_was_stated(key, said) for key, said in stated.items() if not in_force(trader, key, said.in_force)]


@contextlib.contextmanager
def a_place_to_start(site, tmp_path_factory, how: str, stated: dict, trader_config_names_the_file: bool = False):
    """All that a service told its mode ``how`` and its policy as ``stated`` starts from, and
    nothing started: the template - with the mode and what the file says written, and the keys
    the file is to be silent about taken out - where a service reads it by default; a gateway
    whose login manages the account of that mode and no other; and the variables in the
    environment, where they stay until the block ends, as a variable exported to a process
    does. Yields the Stage."""
    template, _ = site
    way = WAYS[how]
    root = tmp_path_factory.mktemp('told')
    with pytest.MonkeyPatch.context() as patch:
        stage = Stage(root, patch)
        try:
            silent = {key for key, said in stated.items() if said.in_the_file is UNSTATED}
            document = {key: value for key, value in template.items() if key not in silent}
            document.update(
                trading_mode=way.in_the_file, root_directory=str(root), config_file=str(stage.config_path),
                logfile=str(root / 'trader.log'), duckdb_path=str(root / 'mmr.duckdb'),
                history_duckdb_path=str(root / 'history.duckdb'))
            document.update({key: said.in_the_file for key, said in stated.items() if key not in silent})
            stage.config_path.write_text(yaml.safe_dump(document))
            environment = {VARIABLE_OF[key]: said.variable for key, said in stated.items() if said.variable is not None}
            if way.variable is not None:
                environment['TRADING_MODE'] = way.variable
            if trader_config_names_the_file:
                environment['TRADER_CONFIG'] = str(stage.config_path)
            for name, value in environment.items():
                patch.setenv(name, value)
            stage.gateway.managed = (way.account,)
            yield stage
        finally:
            stage.close()
            shutil.rmtree(root, ignore_errors=True)


@contextlib.contextmanager
def a_service_that_is_up_as_stated(site, tmp_path_factory, how: str, stated: dict,
                                   trader_config_names_the_file: bool = False):
    """``a_service_that_is_up``, started from ``a_place_to_start``: the real Container, the real
    Trader, its real ``connect()``, the first setup of the connection left to finish. Yields
    that Trader, and what it held when it was only constructed."""
    with a_place_to_start(site, tmp_path_factory, how, stated, trader_config_names_the_file) as stage:
        trader = stage.build(config=str(stage.config_path), managed=(WAYS[how].account,))
        constructed = what_it_holds(trader)
        trader.connect()
        assert stage.settle(lambda: trader.scheduler is not None), 'the first setup of the connection never finished'
        yield trader, constructed


# The three moments at which a service started by its entry point is read.
MOMENTS = ('when the first setup of its connection had finished',
           'when all that its start had set going had run to its end',       # the start-up reconcile is the last of it
           'after the gateway had dropped the connection and it had reconnected')


def started_by_its_entry_point(stage, reading) -> list:
    """``python -m trader.trader_service`` with no ``--config``, as start_mmr.sh runs it, in the
    place ``stage`` (``a_place_to_start``): the real ``main`` - the composition root, and a
    service that goes on running until it is told to stop. Returns ``[(moment, reading(the
    Trader))]`` for the three MOMENTS, each read while the service is up; a service that does
    not start, or does not get as far as the last of them, fails here.

    The account is not flat and not idle - 140 AMD long and 40 AAPL short, a stop working under
    the long and a limit that would cover part of the short - so that the start, its start-up
    reconcile and the reconnect each have a book to read.

    A liberty with time, the Stage's own: the eight seconds before the start-up reconcile and
    the backoff before a reconnect last 10 ms each."""
    (account,) = stage.gateway.managed
    stage.gateway.positions = tuple((account, *position[1:]) for position in POSITIONS)
    stage.gateway.orders = WORKING_ORDERS
    stage.shorten_runtime_sleeps()
    read = []

    async def at_each_moment():
        async def now(moment):
            # ``in_force`` asks the tier's enforcement point through asyncio.run, which a loop
            # that is running refuses: a reading is taken in a thread, beside the loop.
            read.append((moment, await asyncio.to_thread(reading, stage.trader)))

        if not await stage.wait_until(lambda: stage.trader.scheduler is not None):
            return
        await now(MOMENTS[0])
        if not await stage.wait_until(lambda: not stage.pending_tasks()):
            return
        await now(MOMENTS[1])
        stage.trader.client.ib.client.conn.connection_lost(None)                # the gateway closes the socket
        if not await stage.wait_until(lambda: stage.gateway.connections == 2 and not stage.pending_tasks()):
            return
        await now(MOMENTS[2])

    ended = stage.serve(trader_service, at_each_moment, simulation=False, debug=False, config='')
    assert [moment for moment, _ in read] == list(MOMENTS), (
        f'the service did not get that far - it ended as {ended}; left on its loop: '
        f'{[context.get("exception") or context.get("message") for context in stage.unhandled]}')
    return read


# ── ... and the tier ON beside a gate that is OFF ────────────────────────────────────────────
# (added in the third review - no line above this one was changed)
#
# `Trader.connect()` has a branch of its own for ONE state of these keys: the approver tier
# ACTIVE while require_proposal_approval is OFF. (It warns there: the tier asks for a key, and
# nothing keeps the context that proposes from supplying it.) Off is the gate's shipped default,
# so this is the state of an operator who arms the tier and writes nothing else. Of everything
# above that is tried in every run with a VARIABLE in the environment of a service that is up,
# not one statement has a threshold that its variable had set in force in that state:
#
#     the four rows                 keep the other two keys strict in the file, so the gate is
#                                   on - but for the row that switches it off, the one statement
#                                   that reaches the branch, and there the threshold and the
#                                   time-to-live are the file's
#     every spelling of a flag      states the gate alone, over the template's threshold of 0
#     TRIED_IN_EVERY_RUN            has the gate on in four of its five statements, and the
#                                   fifth, EVERY_VARIABLE_LOOSENS, switches the tier off together
#                                   with the gate
#     the entry point               is started as EVERY_VARIABLE_TIGHTENS states, and as
#                                   EVERY_VARIABLE_LOOSENS does
#
# So a `Trader.connect()` that took the threshold from the FILE in that branch - for the live
# account alone, or in either mode - passed every one of them. It failed only where the property
# happened to generate a threshold in its variable in that state: under four of eleven
# Hypothesis seeds it generated none in any of the six ways (with --hypothesis-seed=4711 the
# three Python files of this package passed whole), and with no seed at all the live-only form
# passed one ordinary run of the property in thirty. Started for real with
# APPROVER_REQUIRED_ABOVE_USD=2500.5 over the shipped template, the live Trader on U999 was
# constructed holding (False, 2500.5, one day) and was UP holding (False, 0.0, one day): an
# operator who armed the tier with its variable, trading on the live account with the tier OFF
# - every open above the threshold goes out without a key.
#
# So that state is stated by itself, in the class below under "the tier ON beside a gate that is
# OFF":
#
#     tried in every run            the six statements below - the gate off and the tier on,
#                                   however each comes to be so - in each of the six ways, with
#                                   the file at its default path and named by TRADER_CONFIG
#
#     started by its entry point    three of the six, as `trader_service.main` starts a service
#                                   on a host and in the container, read at the three MOMENTS
#
#     however the three keys are    generated: EVERY example in that state - each key in any of
#     stated in that state          the four places, any spelling of off, any amounts
#
#     the risk limits               the limits written are the limits the gate judges with in
#                                   that state too, at the three MOMENTS - a state that no other
#                                   start which reads a gate's limits is in

# What an operator who arms the tier and nothing else has: the tier's variable ALONE, over the
# shipped template - whose gate is off, whose threshold is 0 and whose time-to-live is a day.
THE_TIERS_VARIABLE_ALONE = {GATE: Stated(False, None, False), TIER: Stated(2500.5, '2500.5', 0),
                            TTL: Stated(24, None, 24)}
# The tier's variable and the time-to-live's, each TIGHTENING a file that has the gate off.
THE_TIER_AND_THE_TIME_TO_LIVE_TIGHTENED = {GATE: Stated(False, None, False), TIER: Stated(2500.5, '2500.5', 9_999_999),
                                           TTL: Stated(2.0, '2', 500)}
# All three variables, every one LOOSENING its file - and the tier, which EVERY_VARIABLE_LOOSENS
# switches off, still ON: looser than the file has it.
EVERY_VARIABLE_LOOSENS_AND_THE_TIER_IS_STILL_ON = {GATE: Stated(False, 'false', True),
                                                   TIER: Stated(9_999_999.0, '9999999', 2500.5),
                                                   TTL: Stated(500.0, '500', 1.5)}
# A trader.yaml that has none of the three keys: the variables are all there is, and the gate's
# says off.
THE_VARIABLES_ALONE_AND_THE_GATE_OFF = {GATE: Stated(False, 'no', UNSTATED), TIER: Stated(5000.0, '5000', UNSTATED),
                                        TTL: Stated(1.5, '1.5', UNSTATED)}
# The time-to-live's variable alone, beside a tier that the FILE has on and a gate it has off.
THE_TIME_TO_LIVES_VARIABLE_ALONE = {GATE: Stated(False, None, False), TIER: Stated(5000, None, 5000),
                                    TTL: Stated(2.0, '2', 500)}
# Three variables that are set and EMPTY - no statement at all - beside a file that has the tier
# on and the gate off: the file's word stands, for all three.
EMPTY_VARIABLES_AND_THE_FILES_TIER_ON = {GATE: Stated(False, '', False), TIER: Stated(5000, '', 5000),
                                         TTL: Stated(1.5, '', 1.5)}
THE_TIER_ON_BESIDE_A_GATE_THAT_IS_OFF = {
    'the variable of the tier alone over the shipped template': THE_TIERS_VARIABLE_ALONE,
    'the variables of the tier and the time-to-live tightening a file that has the gate off':
        THE_TIER_AND_THE_TIME_TO_LIVE_TIGHTENED,
    'all three variables loosening the file and the tier still on': EVERY_VARIABLE_LOOSENS_AND_THE_TIER_IS_STILL_ON,
    'the variables alone over a file that has none of the three keys': THE_VARIABLES_ALONE_AND_THE_GATE_OFF,
    'the variable of the time-to-live alone beside a tier that the file has on': THE_TIME_TO_LIVES_VARIABLE_ALONE,
    'three empty variables beside a file that has the tier on and the gate off': EMPTY_VARIABLES_AND_THE_FILES_TIER_ON,
}
# The three of them that a service started by its entry point is read with. Between the three,
# the tier's variable arms a tier the file has off, tightens one and loosens one; the gate is off
# by the file's word and by its variable; and the time-to-live is the file's, or its variable's
# - shorter than the file's, and longer.
THE_TIER_ON_BESIDE_A_GATE_THAT_IS_OFF_AT_THE_ENTRY_POINT = (
    THE_TIERS_VARIABLE_ALONE, THE_TIER_AND_THE_TIME_TO_LIVE_TIGHTENED, EVERY_VARIABLE_LOOSENS_AND_THE_TIER_IS_STILL_ON)


@st.composite
def three_keys_stated_with_the_tier_on_beside_a_gate_that_is_off(draw):
    """``three_keys_stated``, every draw in that one state: the gate OFF and the tier ON, each
    of the three keys stated in one of the four places - and not all three simply in the file."""
    spelt = draw(st.sampled_from(TestWrittenCorrectlyIsInForceInEitherMode.SPELT[False]))
    threshold, another = draw(st.tuples(positive_money, any_threshold).filter(lambda two: two[0] != two[1]))
    hours, other_hours = draw(st.tuples(positive_hours, positive_hours).filter(lambda two: two[0] != two[1]))
    places = draw(st.tuples(*[st.sampled_from(PLACES)] * 3).filter(lambda three: set(three) != {IN_THE_FILE}))
    return {GATE: stated_in(places[0], False, spelt, True),
            TIER: stated_in(places[1], threshold, repr(threshold), another),
            TTL: stated_in(places[2], hours, repr(hours), other_hours)}


class TestWrittenCorrectlyIsInForceOnAServiceThatIsUp:
    def test_a_trader_that_was_only_constructed_has_no_gate_to_hold_a_limit(self, site):
        """Why the statements above could not be about the gate: there is none until the
        service is started."""
        trader = start(site, {SECTION: STRICT_LIMITS})
        assert trader is not REFUSED and trader.risk_gate is None

    def test_the_limits_tried_in_every_run_are_each_stricter_than_the_code_default(self):
        defaults = dataclasses.asdict(RiskLimits())
        assert set(STRICT_LIMITS) == set(defaults)
        for name, default in defaults.items():
            if name == 'max_opening_orders_per_hour':
                assert default == 0 and STRICT_LIMITS[name] > 0         # the account's order ceiling: 0 is OFF
                continue
            if name.startswith('max_daily_open_notional'):
                assert default == 0 and STRICT_LIMITS[name] > 0         # a turnover cap: 0 is OFF
            elif name == 'min_margin_cushion':
                assert STRICT_LIMITS[name] > default                    # a floor
            else:
                assert STRICT_LIMITS[name] < default, name              # a ceiling
        assert (defaults['max_open_orders'], defaults['max_daily_loss']) == (15, 1000.0)

    @EVERY_WAY
    @given(limits=any_risk_limits)
    @example(limits=STRICT_LIMITS)
    @_EACH_START
    def test_every_risk_limit_written_under_its_section_is_a_limit_the_gate_judges_with(
            self, site, tmp_path_factory, how, limits):
        """For ALL eight limits written, in either mode and each way of naming it: the gate
        of the service that is up - on the account of that mode - holds exactly them."""
        with a_service_that_is_up(site, tmp_path_factory, how, {SECTION: limits}) as trader:
            assert on_the_account_it_was_told(trader, how)
            held = dataclasses.asdict(trader.risk_gate.limits)
            judged_with_another = {name: (held[name], written) for name, written in limits.items() if held[name] != written}
            assert held == limits, (f'{how}: the service on {trader.ib_account} judges with a limit that is not the one '
                                    f'written - (in force, written) = {judged_with_another}')

    @EVERY_WAY
    @given(gate=st.booleans(), threshold=st.one_of(st.just(0), positive_money), hours=positive_hours)
    @example(gate=True, threshold=5000, hours=1.5)      # what an operator going live writes: all three, strict
    @example(gate=True, threshold=0, hours=24)          # each one alone beside the shipped values of the others
    @example(gate=False, threshold=5000, hours=24)
    @example(gate=False, threshold=0, hours=1.5)
    @settings(max_examples=4, deadline=None)
    def test_every_policy_value_written_in_the_file_is_in_force_once_the_service_is_up(
            self, site, tmp_path_factory, how, gate, threshold, hours):
        """The gate, the threshold and the time-to-live, read where they are read above -
        from the Trader, and for the tier from its real enforcement point - AFTER the start."""
        with a_service_that_is_up(site, tmp_path_factory, how, {GATE: gate, TIER: threshold, TTL: hours}) as trader:
            assert on_the_account_it_was_told(trader, how)
            assert trader.require_proposal_approval is gate
            assert in_force(trader, GATE, gate) and in_force(trader, TIER, threshold) and in_force(trader, TTL, hours)

    # ── what a VARIABLE had set (added in the second review: the comment above this class) ──────

    @EVERY_WAY
    @pytest.mark.parametrize('variable, value, key, expected', [
        ('REQUIRE_PROPOSAL_APPROVAL', 'true', GATE, True),
        ('REQUIRE_PROPOSAL_APPROVAL', 'false', GATE, False),
        ('APPROVER_REQUIRED_ABOVE_USD', '2500.5', TIER, 2500.5),
        ('PROPOSAL_TTL_HOURS', '2', TTL, 2.0),
    ])
    def test_the_environment_variable_of_a_policy_key_beats_the_file_once_the_service_is_up(
            self, site, tmp_path_factory, how, variable, value, key, expected):
        """The four rows of ``test_the_environment_variable_of_a_policy_key_beats_the_file``, read
        AFTER the start. The other two keys are in the file, strict, and are read as well."""
        assert VARIABLE_OF[key] == variable
        opposite = {GATE: not expected, TIER: 9_999_999, TTL: 500}[key]
        stated = {**{other: Stated(STRICT[other], None, STRICT[other]) for other in POLICY_KEYS},
                  key: Stated(expected, value, opposite)}
        with a_service_that_is_up_as_stated(site, tmp_path_factory, how, stated) as (trader, constructed):
            assert on_the_account_it_was_told(trader, how)
            assert in_force(trader, key, expected), (
                f'{how}: {variable}={value} over a file that says {opposite} - the service on {trader.ib_account} was '
                f'constructed holding (gate, threshold, time-to-live) = {constructed} and is UP holding {what_it_holds(trader)}')
            assert not_in_force(trader, stated) == []

    @EVERY_WAY
    @pytest.mark.parametrize('expected', [True, False], ids=['on', 'off'])
    def test_every_spelling_of_a_flag_in_the_gates_variable_is_in_force_once_the_service_is_up(
            self, site, tmp_path_factory, how, expected):
        """``test_every_spelling_of_a_flag_in_the_gates_variable_beats_the_file``, read AFTER
        the start: whatever a start does with the variable, it reads it as the Container did."""
        for spelt in TestWrittenCorrectlyIsInForceInEitherMode.SPELT[expected]:
            stated = {GATE: Stated(expected, spelt, not expected)}
            with a_service_that_is_up_as_stated(site, tmp_path_factory, how, stated) as (trader, constructed):
                assert on_the_account_it_was_told(trader, how), repr(spelt)
                assert trader.require_proposal_approval is expected and in_force(trader, GATE, expected), (
                    f'{how}: REQUIRE_PROPOSAL_APPROVAL={spelt!r} over a file that says {not expected} - the service on '
                    f'{trader.ib_account} was constructed with the gate {"on" if constructed[0] else "off"} and is UP '
                    f'with it {"on" if gate_is_on(trader) else "off"}')

    def test_the_statements_tried_in_every_run_mean_what_they_say_and_pull_both_ways(self):
        """So that none of them can drift into agreeing with its file, or all into one direction."""
        spelt = TestWrittenCorrectlyIsInForceInEitherMode.SPELT
        for stated in TRIED_IN_EVERY_RUN:
            assert set(stated) == set(POLICY_KEYS)
            for key, said in stated.items():
                if said.variable in (None, ''):
                    assert said.in_force == said.in_the_file            # no variable, or an empty one: the file's word
                elif key == GATE:
                    assert said.variable in spelt[said.in_force]
                else:
                    assert float(said.variable) == said.in_force
        tightens, loosens = EVERY_VARIABLE_TIGHTENS, EVERY_VARIABLE_LOOSENS
        assert {the_place_of(said) for stated in (tightens, loosens) for said in stated.values()} == {OVER_THE_FILE}
        assert (tightens[GATE].in_force, tightens[GATE].in_the_file) == (True, False)
        assert 0 < tightens[TIER].in_force < tightens[TIER].in_the_file
        assert 0 < tightens[TTL].in_force < tightens[TTL].in_the_file
        assert (loosens[GATE].in_force, loosens[GATE].in_the_file) == (False, True)
        assert loosens[TIER].in_force == 0 < loosens[TIER].in_the_file          # the tier OFF, over a file that has it on
        assert loosens[TTL].in_force > loosens[TTL].in_the_file > 0
        still_on = A_LOOSER_THRESHOLD_STILL_ON[TIER]
        assert the_place_of(still_on) == OVER_THE_FILE and still_on.in_force > still_on.in_the_file > 0
        assert {the_place_of(said) for said in THE_VARIABLES_ALONE.values()} == {WHERE_THE_FILE_IS_SILENT}
        assert {the_place_of(said) for said in EMPTY_VARIABLES.values()} == {BESIDE_AN_EMPTY_VARIABLE}
        # ... and where the file is silent or the variable empty, what must be in force is not the
        # code default either: a start that fell back to it would be seen.
        defaults = inspect.signature(Trader.__init__).parameters
        for stated in (THE_VARIABLES_ALONE, EMPTY_VARIABLES):
            assert all(stated[key].in_force != defaults[key].default for key in POLICY_KEYS)

    @given(stated=three_keys_stated())
    @settings(max_examples=200, deadline=None)
    def test_whatever_is_drawn_is_a_statement_that_means_what_it_says(self, stated):
        """(Nothing is started.) What the property below is handed: three keys, not all simply
        in the file; a variable that spells what must be in force, over a file that says
        something else; and the file's own word wherever there is no variable or an empty one."""
        spelt = TestWrittenCorrectlyIsInForceInEitherMode.SPELT
        assert set(stated) == set(POLICY_KEYS)
        assert {the_place_of(said) for said in stated.values()} != {IN_THE_FILE}
        for key, said in stated.items():
            place = the_place_of(said)
            if place in (IN_THE_FILE, BESIDE_AN_EMPTY_VARIABLE):
                assert said.in_force == said.in_the_file
            else:
                assert said.variable in spelt[said.in_force] if key == GATE else float(said.variable) == said.in_force
                assert place == WHERE_THE_FILE_IS_SILENT or said.in_the_file != said.in_force

    def test_every_place_a_key_can_be_stated_in_is_drawn_for_every_key(self):
        """(Nothing is started.) So that the property below cannot shrink to one place, or to
        one key in its variable, unnoticed."""
        drawn = set()

        @given(stated=three_keys_stated())
        @settings(max_examples=200, deadline=None, database=None)
        def draw(stated):
            drawn.update((key, the_place_of(said)) for key, said in stated.items())

        draw()
        assert drawn == {(key, place) for key in POLICY_KEYS for place in PLACES}

    # An example is a real start. One that fails is reported as it was drawn, every statement that
    # is not in force named: minimising it would cost some hundreds of starts for each way.
    @EVERY_WAY
    @given(stated=three_keys_stated(), by_trader_config=st.booleans())
    @example(stated=EVERY_VARIABLE_TIGHTENS, by_trader_config=False)
    @example(stated=EVERY_VARIABLE_TIGHTENS, by_trader_config=True)
    @example(stated=EVERY_VARIABLE_LOOSENS, by_trader_config=False)
    @example(stated=A_LOOSER_THRESHOLD_STILL_ON, by_trader_config=False)
    @example(stated=THE_VARIABLES_ALONE, by_trader_config=False)
    @example(stated=EMPTY_VARIABLES, by_trader_config=True)
    @settings(max_examples=6, deadline=None, phases=(Phase.explicit, Phase.reuse, Phase.generate))
    def test_however_the_three_keys_are_stated_each_is_in_force_once_the_service_is_up(
            self, site, tmp_path_factory, how, stated, by_trader_config):
        """For ANY way of stating the three keys - each in the file, in its variable over a
        file that says something else or does not have the key, or in the file beside an empty
        variable - with the file at its default path or named by TRADER_CONFIG, in either mode
        and each way of naming it: every one of the three is in force on the service that is up."""
        with a_service_that_is_up_as_stated(site, tmp_path_factory, how, stated, by_trader_config) as (trader, constructed):
            assert on_the_account_it_was_told(trader, how)
            assert not_in_force(trader, stated) == [], (
                f'{how}{", TRADER_CONFIG naming the file" if by_trader_config else ""}: the service on {trader.ib_account} was '
                f'constructed holding (gate, threshold, time-to-live) = {constructed} and is UP holding {what_it_holds(trader)}')

    @EVERY_WAY
    @pytest.mark.parametrize('by_trader_config', [False, True], ids=['the file at its default path', 'TRADER_CONFIG names the file'])
    def test_started_by_its_entry_point_what_the_variables_had_set_stays_in_force(
            self, site, tmp_path_factory, how, by_trader_config):
        """``python -m trader.trader_service`` with no ``--config``, as start_mmr.sh runs it - on
        a host, and in the container, where compose sets TRADER_CONFIG as well. The whole
        composition root runs, not only ``connect()``, and the service goes on running: what the
        three variables had set is read at each of the three MOMENTS. Both ways round: every
        variable tightening its file, and every one loosening it."""
        for stated in (EVERY_VARIABLE_TIGHTENS, EVERY_VARIABLE_LOOSENS):
            with a_place_to_start(site, tmp_path_factory, how, stated, by_trader_config) as stage:
                read = started_by_its_entry_point(
                    stage, lambda trader: (what_it_holds(trader), not_in_force(trader, stated)))
                assert on_the_account_it_was_told(stage.trader, how)
                for moment, (holding, lost) in read:
                    assert lost == [], (
                        f'{how}, started by trader_service.main{" with TRADER_CONFIG naming the file" if by_trader_config else ""}: '
                        f'the service on {stage.trader.ib_account} {moment} held (gate, threshold, time-to-live) = {holding}')

    # ── ... and the limits, at the same three moments (added in the second review) ────────────────

    @EVERY_WAY
    @pytest.mark.parametrize('by_trader_config', [False, True], ids=['the file at its default path', 'TRADER_CONFIG names the file'])
    def test_started_by_its_entry_point_the_limits_written_are_still_the_limits_the_gate_judges_with(
            self, site, tmp_path_factory, how, by_trader_config):
        """The risk-limit statement of this class, through the entry point and at each of the
        three MOMENTS, on a host and as the container has it. That statement reads the gate
        once, when the first setup has finished, and only where nothing names the file: a start
        that put the code defaults back later - when its start-up reconcile runs, on a
        reconnect, or in ``main`` itself - or in the container alone, passed it."""
        template, path = site
        told_the_limits = ({**template, SECTION: STRICT_LIMITS}, path)
        with a_place_to_start(told_the_limits, tmp_path_factory, how, {}, by_trader_config) as stage:
            read = started_by_its_entry_point(stage, lambda trader: dataclasses.asdict(trader.risk_gate.limits))
            assert on_the_account_it_was_told(stage.trader, how)
            for moment, held in read:
                judged_with_another = {name: (held[name], written) for name, written in STRICT_LIMITS.items()
                                       if held[name] != written}
                assert held == STRICT_LIMITS, (
                    f'{how}, started by trader_service.main{" with TRADER_CONFIG naming the file" if by_trader_config else ""}: '
                    f'the service on {stage.trader.ib_account} {moment} judges with a limit that is not the one written - '
                    f'(in force, written) = {judged_with_another}')

    # ── the tier ON beside a gate that is OFF (added in the third review: the comment above this class) ──

    def test_the_statements_with_the_tier_on_beside_a_gate_that_is_off_are_in_that_state_and_mean_what_they_say(
            self, site):
        """(Nothing is started.) So that none of the six can drift out of the state or into
        agreeing with its file, and the six cannot shrink to one way of being off or on."""
        template, _ = site
        spelt = TestWrittenCorrectlyIsInForceInEitherMode.SPELT
        defaults = inspect.signature(Trader.__init__).parameters
        for named, stated in THE_TIER_ON_BESIDE_A_GATE_THAT_IS_OFF.items():
            assert set(stated) == set(POLICY_KEYS), named
            assert stated[GATE].in_force is False and stated[TIER].in_force > 0, named      # the state
            for key, said in stated.items():
                if said.variable in (None, ''):
                    assert said.in_force == said.in_the_file, (named, key)      # no variable, or an empty one: the file's word
                elif key == GATE:
                    assert said.variable in spelt[False], (named, key)
                else:
                    assert float(said.variable) == said.in_force, (named, key)
            # A start that held to its file, or fell back to the code default, is seen: the
            # threshold or the time-to-live has a variable - where it says something, that is not
            # what its file comes to; where it is empty, the file's word is not the code default.
            assert any(stated[key].variable is not None for key in (TIER, TTL)), named
            for key in (TIER, TTL):
                said = stated[key]
                if said.variable == '':
                    assert said.in_force != defaults[key].default, (named, key)
                elif said.variable is not None:
                    its_file_comes_to = defaults[key].default if said.in_the_file is UNSTATED else said.in_the_file
                    assert its_file_comes_to != said.in_force, (named, key)
        every = list(THE_TIER_ON_BESIDE_A_GATE_THAT_IS_OFF.values())
        assert len(every) == 6
        # Between the six, each key is stated in each of the four places.
        assert {(key, the_place_of(said)) for stated in every for key, said in stated.items()} == {
            (key, place) for key in POLICY_KEYS for place in PLACES}
        # The first is the shipped template and ONE thing more - the tier's variable.
        alone = THE_TIERS_VARIABLE_ALONE
        assert {key: said.in_the_file for key, said in alone.items()} == {key: template[key] for key in POLICY_KEYS}
        assert [key for key, said in alone.items() if said.variable is not None] == [TIER]
        # Where the gate's variable switches it off over a file, the file has the gate ON.
        assert all(stated[GATE].in_the_file is True for stated in every if the_place_of(stated[GATE]) == OVER_THE_FILE)
        # The tier's variable arms a tier the file has OFF, tightens one the file has on, and
        # loosens one.
        over_a_file = [stated[TIER] for stated in every if the_place_of(stated[TIER]) == OVER_THE_FILE]
        assert any(said.in_the_file == 0 for said in over_a_file)
        assert any(0 < said.in_force < said.in_the_file for said in over_a_file)
        assert any(said.in_force > said.in_the_file > 0 for said in over_a_file)
        # `connect()` asks one thing more of a tier that is on - whether the position sizer may
        # size a trade ABOVE the threshold: a threshold that a variable had set is on each side
        # of the sizer's shipped cap.
        cap = yaml.safe_load((TEMPLATE.parent / 'position_sizing.yaml').read_text())['max_position_usd']
        set_by_a_variable = [stated[TIER].in_force for stated in every if stated[TIER].variable]
        assert min(set_by_a_variable) < cap < max(set_by_a_variable)
        # The time-to-live's variable is shorter than its file's, and longer.
        lives = [stated[TTL] for stated in every if the_place_of(stated[TTL]) == OVER_THE_FILE]
        assert any(said.in_force < said.in_the_file for said in lives)
        assert any(said.in_force > said.in_the_file for said in lives)
        # ... and the three that a service started by its entry point is read with are three of
        # the six, and what the comment above them says.
        at_the_entry_point = THE_TIER_ON_BESIDE_A_GATE_THAT_IS_OFF_AT_THE_ENTRY_POINT
        assert len(at_the_entry_point) == 3 and all(any(one is stated for stated in every) for one in at_the_entry_point)
        tiers = [stated[TIER] for stated in at_the_entry_point]
        assert {the_place_of(said) for said in tiers} == {OVER_THE_FILE}
        assert any(said.in_the_file == 0 for said in tiers)
        assert any(0 < said.in_force < said.in_the_file for said in tiers)
        assert any(said.in_force > said.in_the_file > 0 for said in tiers)
        assert {the_place_of(stated[GATE]) for stated in at_the_entry_point} == {IN_THE_FILE, OVER_THE_FILE}
        lives = [stated[TTL] for stated in at_the_entry_point]
        assert {the_place_of(said) for said in lives} == {IN_THE_FILE, OVER_THE_FILE}
        assert any(said.in_force < said.in_the_file for said in lives)
        assert any(said.in_force > said.in_the_file for said in lives)

    @EVERY_WAY
    @pytest.mark.parametrize('by_trader_config', [False, True], ids=['the file at its default path', 'TRADER_CONFIG names the file'])
    @pytest.mark.parametrize('named', list(THE_TIER_ON_BESIDE_A_GATE_THAT_IS_OFF))
    def test_a_tier_that_is_on_beside_a_gate_that_is_off_is_in_force_as_stated_once_the_service_is_up(
            self, site, tmp_path_factory, how, by_trader_config, named):
        """The gate OFF and the tier ON - the state ``Trader.connect()`` has a branch of its own
        for - however the two come to be so: each of the six statements, in either mode and
        each way of naming it, on a host and as the container has it. Every one of the three
        keys is in force on the service that is up, as it was stated; and so the tier is on
        and the gate is off."""
        stated = THE_TIER_ON_BESIDE_A_GATE_THAT_IS_OFF[named]
        with a_service_that_is_up_as_stated(site, tmp_path_factory, how, stated, by_trader_config) as (trader, constructed):
            assert on_the_account_it_was_told(trader, how)
            assert not_in_force(trader, stated) == [], (
                f'{how}{", TRADER_CONFIG naming the file" if by_trader_config else ""}: {named} - the service on '
                f'{trader.ib_account} was constructed holding (gate, threshold, time-to-live) = {constructed} and is UP '
                f'holding {what_it_holds(trader)}')
            assert not gate_is_on(trader) and not tier_is_off(trader)

    @EVERY_WAY
    @pytest.mark.parametrize('by_trader_config', [False, True], ids=['the file at its default path', 'TRADER_CONFIG names the file'])
    def test_started_by_its_entry_point_a_tier_that_is_on_beside_a_gate_that_is_off_stays_in_force_as_stated(
            self, site, tmp_path_factory, how, by_trader_config):
        """``test_started_by_its_entry_point_what_the_variables_had_set_stays_in_force``, in the
        state that neither of its two statements is in. ``trader_service.main`` on a host and as
        the container has it, read at each of the three MOMENTS: the tier's variable alone over
        the shipped template; the tier's and the time-to-live's tightening a file that has the
        gate off; and all three variables loosening the file, the tier still on."""
        for stated in THE_TIER_ON_BESIDE_A_GATE_THAT_IS_OFF_AT_THE_ENTRY_POINT:
            with a_place_to_start(site, tmp_path_factory, how, stated, by_trader_config) as stage:
                read = started_by_its_entry_point(
                    stage, lambda trader: (what_it_holds(trader), not_in_force(trader, stated)))
                assert on_the_account_it_was_told(stage.trader, how)
                for moment, (holding, lost) in read:
                    assert lost == [], (
                        f'{how}, started by trader_service.main{" with TRADER_CONFIG naming the file" if by_trader_config else ""}: '
                        f'the service on {stage.trader.ib_account} {moment} held (gate, threshold, time-to-live) = {holding}')

    @given(stated=three_keys_stated_with_the_tier_on_beside_a_gate_that_is_off())
    @settings(max_examples=200, deadline=None)
    def test_whatever_is_drawn_in_that_state_is_in_it_and_means_what_it_says(self, stated):
        """(Nothing is started.) What the property below is handed: the gate off and the tier
        on; the three keys not all simply in the file; a variable that spells what must be in
        force, over a file that says something else; and the file's own word wherever there is
        no variable or an empty one."""
        spelt = TestWrittenCorrectlyIsInForceInEitherMode.SPELT
        assert set(stated) == set(POLICY_KEYS)
        assert stated[GATE].in_force is False and stated[TIER].in_force > 0
        assert {the_place_of(said) for said in stated.values()} != {IN_THE_FILE}
        for key, said in stated.items():
            place = the_place_of(said)
            if place in (IN_THE_FILE, BESIDE_AN_EMPTY_VARIABLE):
                assert said.in_force == said.in_the_file
            else:
                assert said.variable in spelt[False] if key == GATE else float(said.variable) == said.in_force
                assert place == WHERE_THE_FILE_IS_SILENT or said.in_the_file != said.in_force

    def test_in_that_state_every_place_a_key_can_be_stated_in_is_drawn_for_every_key(self):
        """(Nothing is started.) So that the property below cannot shrink to one way of being
        off, or to one way of being on, unnoticed."""
        drawn = set()

        @given(stated=three_keys_stated_with_the_tier_on_beside_a_gate_that_is_off())
        @settings(max_examples=200, deadline=None, database=None)
        def draw(stated):
            drawn.update((key, the_place_of(said)) for key, said in stated.items())

        draw()
        assert drawn == {(key, place) for key in POLICY_KEYS for place in PLACES}

    # As above: an example is a real start, and one that fails is reported as it was drawn.
    @EVERY_WAY
    @given(stated=three_keys_stated_with_the_tier_on_beside_a_gate_that_is_off(), by_trader_config=st.booleans())
    @settings(max_examples=6, deadline=None, phases=(Phase.explicit, Phase.reuse, Phase.generate))
    def test_however_the_three_keys_are_stated_a_tier_on_beside_a_gate_that_is_off_is_in_force_once_the_service_is_up(
            self, site, tmp_path_factory, how, stated, by_trader_config):
        """``test_however_the_three_keys_are_stated_each_is_in_force_once_the_service_is_up``
        with EVERY example in that state. For any way of stating the three keys that leaves the
        gate OFF and the tier ON - each key in the file, in its variable over a file that says
        something else or does not have the key, or in the file beside an empty variable - with
        the file at its default path or named by TRADER_CONFIG, in either mode and each way of
        naming it: every one of the three is in force on the service that is up."""
        with a_service_that_is_up_as_stated(site, tmp_path_factory, how, stated, by_trader_config) as (trader, constructed):
            assert on_the_account_it_was_told(trader, how)
            assert not_in_force(trader, stated) == [], (
                f'{how}{", TRADER_CONFIG naming the file" if by_trader_config else ""}: the service on {trader.ib_account} was '
                f'constructed holding (gate, threshold, time-to-live) = {constructed} and is UP holding {what_it_holds(trader)}')
            assert not gate_is_on(trader) and not tier_is_off(trader)

    @EVERY_WAY
    @pytest.mark.parametrize('by_trader_config', [False, True], ids=['the file at its default path', 'TRADER_CONFIG names the file'])
    def test_started_by_its_entry_point_with_the_tier_on_beside_a_gate_that_is_off_the_gate_judges_with_the_limits_written(
            self, site, tmp_path_factory, how, by_trader_config):
        """``test_started_by_its_entry_point_the_limits_written_are_still_the_limits_the_gate_judges_with``
        in that state: at each of the three MOMENTS the service is in it, and its gate holds
        exactly the limits written. Every other start of this file that reads a gate's limits
        has the shipped policy - the tier off - so limits put back to the code defaults where
        the tier is on beside a gate that is off were read by nothing."""
        template, path = site
        told_the_limits = ({**template, SECTION: STRICT_LIMITS}, path)
        stated = THE_TIER_AND_THE_TIME_TO_LIVE_TIGHTENED
        with a_place_to_start(told_the_limits, tmp_path_factory, how, stated, by_trader_config) as stage:
            read = started_by_its_entry_point(stage, lambda trader: (
                gate_is_on(trader), tier_is_off(trader), dataclasses.asdict(trader.risk_gate.limits)))
            assert on_the_account_it_was_told(stage.trader, how)
            for moment, (gate_on, tier_off, held) in read:
                assert not gate_on and not tier_off, f'{how}: {moment} the service was not in that state'
                judged_with_another = {name: (held[name], written) for name, written in STRICT_LIMITS.items()
                                       if held[name] != written}
                assert held == STRICT_LIMITS, (
                    f'{how}, started by trader_service.main{" with TRADER_CONFIG naming the file" if by_trader_config else ""}: '
                    f'the service on {stage.trader.ib_account}, its tier on beside a gate that is off, {moment} judges with '
                    f'a limit that is not the one written - (in force, written) = {judged_with_another}')


class TestWrittenWronglyIsRefusedOrStricterInEitherMode:
    @EVERY_WAY
    @given(hours=not_hours)
    @example(hours='soon')
    @example(hours=float('nan'))
    @example(hours=True)
    @_EACH_WAY
    def test_a_time_to_live_that_is_not_a_number_of_hours_refuses_to_start(self, site, how, hours):
        with told(how) as mode:
            assert start(site, mode) is not REFUSED             # the way itself starts ...
            assert start(site, {**mode, TTL: hours}) is REFUSED     # ... and this does not

    @EVERY_WAY
    @given(text=text_for_a_flag)
    @example(text='false')
    @example(text='off')
    @example(text='0')
    @_EACH_WAY
    def test_text_where_the_approval_flag_should_be_never_switches_the_gate_off(self, site, how, text):
        with told(how) as mode:
            trader = start(site, {**mode, GATE: text})
            assert trader is REFUSED or (gate_is_on(trader) and on_the_account_it_was_told(trader, how))

    @EVERY_WAY
    @given(text=st.one_of(st.sampled_from(['5,000', '5000', '$5000', '5k', '5e3', 'five thousand', '0']),
                          st.text(min_size=1, max_size=8)))
    @example(text='0')
    @example(text='5,000')
    @_EACH_WAY
    def test_text_where_the_threshold_should_be_is_never_read_as_tier_off(self, site, how, text):
        with told(how) as mode:
            trader = start(site, {**mode, TIER: text})
            assert trader is REFUSED or (not tier_is_off(trader) and on_the_account_it_was_told(trader, how))


# The statements that failed until 2026-12-15 (BUG-90), for each mode. They are made per MODE
# and not once for both, so that a fix which holds in one mode only fails the other's; within
# a mode the way it is named is drawn.

def _told_it_is(mode: str):
    return st.sampled_from([how for how, way in WAYS.items() if way.paper is (mode == 'paper')])


EITHER_MODE = pytest.mark.parametrize('mode', ['paper', 'live'])


class TestWrittenWronglyAndSilentlyNotInForceInEitherMode:
    @EITHER_MODE
    @given(data=st.data())
    @_SETTINGS
    def test_a_misspelt_policy_key_refuses_to_start_or_is_in_force(self, site, mode, data):
        template, _ = site
        how = data.draw(_told_it_is(mode))
        key, misspelt = data.draw(misspelt_policy_keys(frozenset(template)))
        with told(how) as the_mode:
            trader = start(site, {**the_mode, misspelt: STRICT[key]}, remove=(key,))
            assert trader is REFUSED or in_force(trader, key, STRICT[key]) or (
                refuses_opens(trader) and on_the_account_it_was_told(trader, how)), \
                f'{how}: `{misspelt}: {STRICT[key]}` started with {key} not in force and openings not refused'

    @EITHER_MODE
    @given(data=st.data())
    @_SETTINGS
    def test_a_misspelt_risk_limits_section_is_refused_wherever_it_is_read_or_is_in_force(self, site, mode, data):
        template, path = site
        how = data.draw(_told_it_is(mode))
        misspelt = data.draw(one_slip_of_the_hand(SECTION, frozenset(template) | {SECTION}))
        written = {'max_open_orders': 1, 'max_daily_loss': 50.0}        # stricter than the defaults (15 / 1000.0)
        with told(how) as the_mode:
            trader = start(site, {**the_mode, misspelt: written})
            try:
                loaded = RiskLimits.load(str(path))
            except Exception:       # noqa: BLE001 - refused where the limits are read
                return
            on_its_account = trader is not REFUSED and on_the_account_it_was_told(trader, how)
        assert (trader is REFUSED or (loaded.max_open_orders, loaded.max_daily_loss) == (1, 50.0)
                or (refuses_opens(trader) and on_its_account)), \
            f'{how}: `{misspelt}:` started on max_open_orders={loaded.max_open_orders}, max_daily_loss={loaded.max_daily_loss}'

    @EITHER_MODE
    @given(data=st.data(), written=st.one_of(
        st.integers(min_value=-10 ** 9, max_value=-1),
        st.floats(max_value=-0.01, min_value=-1e9, allow_nan=False, allow_infinity=False),
        st.sampled_from(['5,000', '$5000', '5k', '5 000', 'five thousand']),
        st.just(True)))
    @_SETTINGS
    def test_a_threshold_that_no_reading_makes_an_amount_refuses_to_start(self, site, mode, data, written):
        how = data.draw(_told_it_is(mode))
        with told(how) as the_mode:
            trader = start(site, {**the_mode, TIER: written})
            on_its_account = trader is not REFUSED and on_the_account_it_was_told(trader, how)
        assert trader is REFUSED or (refuses_opens(trader) and on_its_account), \
            f'{how}: started holding approver_required_above_usd={trader.approver_required_above_usd!r}, and opens'
        assert trader is REFUSED or a_negative_number(written) or not tier_is_off(trader)
