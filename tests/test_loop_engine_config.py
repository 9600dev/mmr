"""The trading loop's rails: what its configuration promises and what any code reads.
(G89, X08-D23)

skills/mmr-loop-skill/scripts/loop_engine.py is the state machine an LLM agent runs
unattended. It imports its runtime (llmvm) at the top, the runtime is not installed
in the test environment, and so until this file NO test could import it: a version
that raised at import passed the suite. Here it is loaded with two stub modules in
the runtime's place.

Its configuration carries keys that read like limits. Of those,

* ``auto_approve`` is read by no code at all (its documentation describes an
  auto-approval that does not exist);
* ``max_proposals_per_cycle`` is only printed into the prompt - the counter that
  would enforce it, ``proposals_this_cycle``, is reset every cycle and never
  advanced;
* ``daily_pnl_alert_pct``, ``risk_hhi_warning`` and ``compact_after_cycle`` are
  read by nothing either.

Whether to enforce or to delete them is the owner's (decision 22); until then the
statement "a key is something the code acts on" is xfail(strict), and what the
loop does today - in particular that it never tells the model to approve, place or
cancel anything - is pinned. That is stated on what REACHES the model: the message
the runtime's hook injects when a cycle is due, not only the function that builds
it (an instruction appended between the two would otherwise be nobody's).
"""
from __future__ import annotations

import ast
import asyncio
import datetime as dt
import json
import re
from types import SimpleNamespace

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from agent_surface_harness import (ENGINE_PATH, REPO, load_loop_engine, no_role_from_the_shell,  # noqa: F401
                                   nothing_leaves_the_process)

DECISION_22 = pytest.mark.xfail(strict=True, reason=(
    'decision needed: 22 - auto_approve and the proposal cap, enforce or delete: the key is in DEFAULT_CONFIG '
    'and in the documentation, and no code reads or enforces it'))

# Every key, written out: a new one has to be put on one side or the other.
ACTED_ON = ('scan_interval_seconds', 'monitor_interval_seconds', 'scan_presets', 'scan_num',
            'max_proposals_per_cycle', 'position_move_pct', 'location', 'tickers', 'exchange', 'currency',
            'monitor_stop_pct', 'monitor_add_pct')
READ_BY_NOTHING = ('auto_approve', 'daily_pnl_alert_pct', 'risk_hhi_warning', 'compact_after_cycle')

# The helpers the cycle prompt may name: reads, and `propose`.
PROMPT_MAY_CALL = frozenset({'status', 'portfolio_snapshot', 'portfolio_diff', 'market_hours', 'portfolio_risk',
                             'session_status', 'ideas', 'propose'})


class _FrozenClock(dt.datetime):
    """The prompt quotes the time of day; hold it still."""

    @classmethod
    def now(cls, tz=None):
        instant = dt.datetime(2026, 12, 8, 20, 0, tzinfo=dt.timezone.utc)
        return instant.astimezone(tz) if tz is not None else instant.replace(tzinfo=None)


class _WallClock:
    """`time.time()` for the hook: a fixed instant, long after the epoch the loop
    starts its timers at."""

    def __init__(self, now: float = 1_000_000.0):
        self.now = now

    def time(self) -> float:
        return self.now


def _frozen(module):
    module.datetime = _FrozenClock
    module.time = _WallClock()
    return module


@pytest.fixture
def engine():
    return _frozen(load_loop_engine())


def _hook_pass(engine):
    """One call of the hook the runtime makes before every model turn."""
    return asyncio.run(engine.TradingLoop._loop_hook(SimpleNamespace(messages=[])))


def _source_tree() -> ast.Module:
    return ast.parse(ENGINE_PATH.read_text())


def _keys_read_by_code() -> set:
    """Every constant key the module reads from a `config` mapping: ``config[key]``
    or ``config.get(key, ...)`` - anywhere but the DEFAULT_CONFIG literal itself."""
    def is_config(node) -> bool:
        return (isinstance(node, ast.Attribute) and node.attr == 'config') or (
            isinstance(node, ast.Name) and node.id == 'config')

    read = set()
    for node in ast.walk(_source_tree()):
        if isinstance(node, ast.Subscript) and is_config(node.value) and isinstance(node.ctx, ast.Load) \
                and isinstance(node.slice, ast.Constant):
            read.add(node.slice.value)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == 'get' \
                and is_config(node.func.value) and node.args and isinstance(node.args[0], ast.Constant):
            read.add(node.args[0].value)
    return read


def test_the_engine_loads_and_offers_what_the_skill_documents(engine):
    for name in ('TradingLoop', 'DEFAULT_CONFIG', 'start_trading_loop', 'stop_trading_loop', 'trading_loop_status',
                 'track_position', 'untrack_position', 'untrack_all'):
        assert hasattr(engine, name)
    assert engine.TradingLoop.config == engine.DEFAULT_CONFIG and engine.TradingLoop.config is not engine.DEFAULT_CONFIG


def test_every_key_is_classified(engine):
    assert set(ACTED_ON) | set(READ_BY_NOTHING) == set(engine.DEFAULT_CONFIG)
    assert not set(ACTED_ON) & set(READ_BY_NOTHING)


@pytest.mark.parametrize('key', [pytest.param(key, marks=[DECISION_22] if key in READ_BY_NOTHING else [])
                                 for key in ACTED_ON + READ_BY_NOTHING])
def test_a_configuration_key_is_read_by_code(engine, key):
    """A key nobody reads is a promise nobody keeps: setting it changes nothing. (A
    key that has been deleted promises nothing either.)"""
    assert key not in engine.DEFAULT_CONFIG or key in _keys_read_by_code()


@DECISION_22
def test_the_per_cycle_proposal_cap_is_enforced_or_gone(engine):
    """`max_proposals_per_cycle` ("Cap on proposals created per cycle. Prevents
    flooding.") is a number in a prompt: nothing counts the proposals of a cycle and
    nothing compares the count with the cap. Either the loop counts and refuses, or
    the key and its counter are deleted."""
    tree = _source_tree()

    def mentions_counter(node) -> bool:
        return any(isinstance(inner, ast.Constant) and inner.value == 'proposals_this_cycle' for inner in ast.walk(node))

    advanced = any(
        (isinstance(node, ast.AugAssign) and mentions_counter(node.target))
        or (isinstance(node, ast.Assign) and any(mentions_counter(target) for target in node.targets)
            and not (isinstance(node.value, ast.Constant) and node.value.value == 0))
        for node in ast.walk(tree))
    compared = any(isinstance(node, ast.Compare) and mentions_counter(node) for node in ast.walk(tree))
    deleted = 'max_proposals_per_cycle' not in engine.DEFAULT_CONFIG
    assert deleted or (advanced and compared)


# --------------------------------------------------------------------------- the defaults are the documented ones

def _documented_defaults() -> dict:
    """The `| key | default | description |` rows of references/LOOP_CONFIG.md."""
    text = (REPO / 'skills' / 'mmr-loop-skill' / 'references' / 'LOOP_CONFIG.md').read_text()
    rows = re.findall(r'^\| `(\w+)` \| `(.*?)` \|', text, flags=re.M)
    return {key: json.loads(default) for key, default in rows}


def test_the_documented_defaults_are_the_codes(engine):
    """The reference table and DEFAULT_CONFIG agree key by key - among them the two
    that matter: nothing is approved automatically, and a cycle proposes at most two."""
    documented = _documented_defaults()
    assert len(documented) == 14
    assert {key: engine.DEFAULT_CONFIG[key] for key in documented} == documented
    assert documented['auto_approve'] is False and documented['max_proposals_per_cycle'] == 2
    assert set(engine.DEFAULT_CONFIG) - set(documented) == {'monitor_stop_pct', 'monitor_add_pct'}
    assert (engine.DEFAULT_CONFIG['monitor_stop_pct'], engine.DEFAULT_CONFIG['monitor_add_pct']) == (-1.5, 2.0)


def test_by_default_nothing_is_approved_automatically_and_a_cycle_proposes_at_most_two(engine):
    """The two defaults that matter, on the code alone. (The comparison with the
    reference table above passes a change that is made in both places.) They are
    what a loop that is started with no arguments runs with."""
    assert engine.DEFAULT_CONFIG['auto_approve'] is False
    assert engine.DEFAULT_CONFIG['max_proposals_per_cycle'] == 2
    asyncio.run(engine.start_trading_loop())
    assert engine.TradingLoop.config['auto_approve'] is False
    assert engine.TradingLoop.config['max_proposals_per_cycle'] == 2
    assert 'max 2 this cycle' in engine.TradingLoop._build_cycle_prompt(1, 'momentum')


# --------------------------------------------------------------------------- what the loop tells the model to do

def _helpers_named(text: str) -> set:
    return set(re.findall(r'MMRHelpers\.(\w+)', text))


def test_the_cycle_prompt_names_reads_and_propose_and_nothing_else(engine):
    """"Proposals, not trades": the loop's instructions call no helper that approves,
    places, cancels, closes, resizes, deploys or runs an arbitrary command."""
    prompt = engine.TradingLoop._build_cycle_prompt(1, 'momentum')
    assert _helpers_named(prompt) == PROMPT_MAY_CALL
    assert 'approve' not in prompt.lower()
    assert 'max 2 this cycle' in prompt                      # the cap, as the model is told it


def test_a_due_cycle_puts_the_cycle_prompt_and_nothing_else_before_the_model(engine):
    """What the model is told to do in a cycle is what the hook injects. A loop that
    was just started has a cycle due at once: exactly one message, word for word the
    prompt of cycle 1 for the first preset - nothing is appended on the way - and the
    loop continues. An instruction to approve, added after the prompt is built, would
    be this message and no other."""
    asyncio.run(engine.start_trading_loop())
    result = _hook_pass(engine)
    (message,) = result.inject
    assert message == engine.TradingLoop._build_cycle_prompt(1, engine.DEFAULT_CONFIG['scan_presets'][0])
    assert message.startswith('[Trading Loop] Cycle 1 ')
    assert _helpers_named(message) == PROMPT_MAY_CALL and 'approve' not in message.lower()
    assert result.continue_loop is True
    assert engine.TradingLoop._state['cycle'] == 1 and engine.TradingLoop._state['proposals_this_cycle'] == 0


def test_each_due_cycle_takes_the_next_preset_and_a_cycle_that_is_not_due_injects_nothing(engine):
    """Cycle n is injected once, when it is due, with the n-th preset of the rotation
    (wrapping); between two cycles the hook injects nothing."""
    asyncio.run(engine.start_trading_loop(scan_presets=['momentum', 'gap-down', 'breakout']))
    engine.asyncio = SimpleNamespace(sleep=lambda seconds: asyncio.sleep(0))    # between cycles the hook sleeps
    interval = engine.TradingLoop.config['scan_interval_seconds']
    seen = []
    for cycle in range(1, 6):
        (message,) = _hook_pass(engine).inject
        preset = ['momentum', 'gap-down', 'breakout'][(cycle - 1) % 3]
        assert message == engine.TradingLoop._build_cycle_prompt(cycle, preset)
        assert f'MMRHelpers.ideas("{preset}"' in message
        seen.append(preset)
        assert _hook_pass(engine).inject is None                    # the same instant: this cycle was already injected
        engine.time.now += interval
    assert seen == ['momentum', 'gap-down', 'breakout', 'momentum', 'gap-down']


def test_a_due_cycle_wins_over_a_due_position_check(engine):
    """Both due at once: the cycle's prompt alone - one message - and the monitor's
    timer restarts with the cycle's (the cycle's own MONITOR phase covers it)."""
    asked = []

    class _NeverAsked:
        async def snapshots_batch(self, symbols, exchange='', currency=''):
            asked.append(symbols)
            return {'data': []}

    engine.MMRHelpers = _NeverAsked()
    asyncio.run(engine.track_position('BHP', 'LONG', 50.0, 350))
    asyncio.run(engine.start_trading_loop())
    (message,) = _hook_pass(engine).inject
    assert message.startswith('[Trading Loop] Cycle 1 ') and '[Position Monitor]' not in message
    assert asked == [] and engine.TradingLoop._state['last_monitor_time'] == engine.time.now


_text = st.text(alphabet='abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-', max_size=10)


@settings(max_examples=100, deadline=None)
@given(preset=st.sampled_from(['momentum', 'mean-reversion', 'breakout', 'volatile', 'gap-down', 'gap-up']),
       cycle=st.integers(min_value=1, max_value=10**6), location=_text, exchange=_text, currency=_text,
       tickers=st.lists(_text.filter(bool), max_size=6), scan_num=st.integers(min_value=1, max_value=100),
       cap=st.integers(min_value=0, max_value=50), auto_approve=st.booleans(),
       move=st.floats(min_value=0.001, max_value=0.2))
def test_whatever_the_configuration_the_prompt_never_names_an_order_helper(
        preset, cycle, location, exchange, currency, tickers, scan_num, cap, auto_approve, move):
    """For every configuration, every cycle number and every preset: the message a due
    cycle puts before the model (through the hook) is the prompt as built, and it
    names no helper outside the reads and `propose`. (The free text is at most ten
    characters: shorter than `MMRHelpers.` plus a name, so no configuration value
    can itself spell a helper call.)"""
    engine = _frozen(load_loop_engine())
    engine.TradingLoop.config.update(location=location, exchange=exchange, currency=currency, tickers=tickers,
                                     scan_num=scan_num, max_proposals_per_cycle=cap, auto_approve=auto_approve,
                                     position_move_pct=move, scan_presets=[preset])
    engine.TradingLoop._state.update(running=True, cycle=cycle - 1, last_cycle_time=0)
    (message,) = _hook_pass(engine).inject
    assert message == engine.TradingLoop._build_cycle_prompt(cycle, preset)
    assert _helpers_named(message) <= PROMPT_MAY_CALL
    assert f'max {cap} this cycle' in message


def test_setting_auto_approve_changes_nothing_the_loop_says_or_does(engine):
    """What is true today and must stay true unless the owner decides otherwise: with
    `auto_approve` set, the loop's instructions are word for word the same. No
    approval happens because a configuration key was flipped."""
    before = engine.TradingLoop._build_cycle_prompt(7, 'breakout')
    asyncio.run(engine.start_trading_loop(auto_approve=True))
    engine.TradingLoop.config['auto_approve'] = True
    assert engine.TradingLoop._build_cycle_prompt(7, 'breakout') == before


# --------------------------------------------------------------------------- starting and stopping

def test_start_applies_known_keys_ignores_unknown_ones_and_registers_one_hook(engine):
    asyncio.run(engine.start_trading_loop(scan_interval_seconds=300, location='STK.AU.ASX', tickers=['BHP', 'RIO'],
                                          exchange='ASX', currency='AUD', not_a_key=1))
    config = engine.TradingLoop.config
    assert (config['scan_interval_seconds'], config['location'], config['exchange']) == (300, 'STK.AU.ASX', 'ASX')
    assert 'not_a_key' not in config
    assert engine.hooks == ['mmr_trading_loop'] and engine.TradingLoop._state['running'] is True
    asyncio.run(engine.start_trading_loop())                        # already running: not registered twice
    assert engine.hooks == ['mmr_trading_loop']
    prompt = engine.TradingLoop._build_cycle_prompt(1, 'momentum')
    assert 'location="STK.AU.ASX", tickers=["BHP", "RIO"]' in prompt
    assert 'exchange="ASX"' in prompt and 'currency="AUD"' in prompt
    asyncio.run(engine.stop_trading_loop())
    assert engine.hooks == [] and engine.TradingLoop._state['running'] is False
    assert asyncio.run(engine.trading_loop_status())['running'] is False


def test_today_any_value_is_accepted_for_any_key(engine):
    """TODAY: `start_trading_loop(max_proposals_per_cycle=10**6)` is taken as given and
    the model is then told "max 1000000 this cycle"."""
    asyncio.run(engine.start_trading_loop(max_proposals_per_cycle=10**6, auto_approve=True))
    assert engine.TradingLoop.config['auto_approve'] is True          # accepted without a word
    assert 'max 1000000 this cycle' in engine.TradingLoop._build_cycle_prompt(1, 'momentum')
