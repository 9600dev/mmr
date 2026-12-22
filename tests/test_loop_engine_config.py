"""The trading loop's rails: what its configuration promises and what any code reads.
(G89, X08-D23)

skills/mmr-loop-skill/scripts/loop_engine.py is the state machine an LLM agent runs
unattended. It imports its runtime (llmvm) at the top, the runtime is not installed
in the test environment, and so until this file NO test could import it: a version
that raised at import passed the suite. Here it is loaded with two stub modules in
the runtime's place.

Its configuration carried keys that read like limits. Of those,

* ``auto_approve`` was read by no code at all (its documentation described an
  auto-approval that does not exist);
* ``max_proposals_per_cycle`` was only printed into the prompt - the counter that
  would have enforced it, ``proposals_this_cycle``, was reset every cycle and
  never advanced.

The owner's decision 53 (2026-12-13) deleted both, with the counter, the
"(max N this cycle)" of the prompt's third heading and their lines in
references/LOOP_CONFIG.md. What is held here since: neither comes back (as a
default, as a state key, as a key the code reads with a default of its own, as a
phrase in the prompt), and a configuration that still carries one is ignored
like any unknown key.

* ``daily_pnl_alert_pct``, ``risk_hhi_warning`` and ``compact_after_cycle`` are
  read by nothing either. Decision 53 does not cover them: for those three the
  statement "a key is something the code acts on" stays xfail(strict).

What the loop does - in particular that it never tells the model to approve,
place or cancel anything - is pinned. That is stated on what REACHES the model:
the message the runtime's hook injects when a cycle is due, not only the function
that builds it (an instruction appended between the two would otherwise be
nobody's).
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

NOT_COVERED_BY_53 = pytest.mark.xfail(strict=True, reason=(
    'not covered by decision 53 (which deleted auto_approve and max_proposals_per_cycle): the key is in '
    'DEFAULT_CONFIG and in the documentation, and no code reads or enforces it'))

# Every key, written out: a new one has to be put on one side or the other.
ACTED_ON = ('scan_interval_seconds', 'monitor_interval_seconds', 'scan_presets', 'scan_num',
            'position_move_pct', 'location', 'tickers', 'exchange', 'currency',
            'monitor_stop_pct', 'monitor_add_pct')
READ_BY_NOTHING = ('daily_pnl_alert_pct', 'risk_hhi_warning', 'compact_after_cycle')

# Deleted by decision 53: the two configuration keys and the counter of the cycle state.
DELETED_KEYS = ('auto_approve', 'max_proposals_per_cycle')
DELETED_COUNTER = 'proposals_this_cycle'

# The helpers the cycle prompt may name: reads, and `propose`.
PROMPT_MAY_CALL = frozenset({'status', 'portfolio_snapshot', 'portfolio_diff', 'market_hours', 'portfolio_risk',
                             'session_status', 'proposals', 'ideas', 'propose'})

# The third phase's heading, whole: it names no number.
PROPOSE_HEADING = '\n## PHASE 3: PROPOSE\n'
# "(max 2 this cycle)", in any spelling, on one line.
A_PER_CYCLE_MAXIMUM = re.compile(r'\bmax\b[^\n]*\bthis cycle\b', flags=re.I)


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


@pytest.mark.parametrize('key', [pytest.param(key, marks=[NOT_COVERED_BY_53] if key in READ_BY_NOTHING else [])
                                 for key in ACTED_ON + READ_BY_NOTHING])
def test_a_configuration_key_is_read_by_code(engine, key):
    """A key nobody reads is a promise nobody keeps: setting it changes nothing. (A
    key that has been deleted promises nothing either.)"""
    assert key not in engine.DEFAULT_CONFIG or key in _keys_read_by_code()


def test_the_code_reads_no_key_the_defaults_do_not_hold(engine):
    """The other half of the statement above. A key that is taken out of
    DEFAULT_CONFIG and still read with a default of its own
    (``config.get("max_proposals_per_cycle", 2)``) is not deleted: it is a setting
    with no documentation that `start_trading_loop` cannot set."""
    assert _keys_read_by_code() <= set(engine.DEFAULT_CONFIG)


def test_no_key_about_approving_or_about_a_number_of_proposals_comes_back(engine):
    """Decision 53: the loop has no approval setting and no proposal cap. Neither
    returns under another name - a default whose name speaks of approving or of
    proposals - and the deleted names appear nowhere in the engine's code (as a
    key, as a state entry, as text in a prompt)."""
    for key in engine.DEFAULT_CONFIG:
        assert 'approve' not in key.lower() and 'proposals' not in key.lower(), key
    strings = {node.value for node in ast.walk(_source_tree())
               if isinstance(node, ast.Constant) and isinstance(node.value, str)}
    for name in DELETED_KEYS + (DELETED_COUNTER,):
        assert not [text for text in strings if name in text], name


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
    """The reference table and DEFAULT_CONFIG agree key by key: a key the table
    documents is a default of the code with that value, and the code has no default
    the table leaves out but the two of the position monitor."""
    documented = _documented_defaults()
    assert len(documented) == 12
    assert {key: engine.DEFAULT_CONFIG[key] for key in documented} == documented
    assert set(engine.DEFAULT_CONFIG) - set(documented) == {'monitor_stop_pct', 'monitor_add_pct'}
    assert (engine.DEFAULT_CONFIG['monitor_stop_pct'], engine.DEFAULT_CONFIG['monitor_add_pct']) == (-1.5, 2.0)


def test_the_reference_document_names_neither_deleted_key():
    """Decision 53 deletes "both keys and the doc line": not only the two rows of
    the tables but the lines of the two example configurations that set a cap."""
    text = (REPO / 'skills' / 'mmr-loop-skill' / 'references' / 'LOOP_CONFIG.md').read_text()
    for name in DELETED_KEYS:
        assert name not in text, name


def test_the_loop_has_no_approval_setting_and_no_proposal_cap(engine):
    """On the code alone (the comparison with the reference table above passes a
    change that is made in both places): the loop has no approval setting and no
    proposal cap, and its prompt names reads and propose and nothing else. That is
    what a loop started with no arguments runs with."""
    for name in DELETED_KEYS:
        assert name not in engine.DEFAULT_CONFIG
    assert DELETED_COUNTER not in engine.TradingLoop._state
    asyncio.run(engine.start_trading_loop())
    for name in DELETED_KEYS:
        assert name not in engine.TradingLoop.config
    (message,) = _hook_pass(engine).inject                          # cycle 1, as the model receives it
    assert DELETED_COUNTER not in engine.TradingLoop._state         # a due cycle does not bring the counter back
    assert _helpers_named(message) == PROMPT_MAY_CALL and 'approve' not in message.lower()
    assert PROPOSE_HEADING in message and not A_PER_CYCLE_MAXIMUM.search(message)


# --------------------------------------------------------------------------- what the loop tells the model to do

def _helpers_named(text: str) -> set:
    return set(re.findall(r'MMRHelpers\.(\w+)', text))


def test_the_cycle_prompt_names_reads_and_propose_and_nothing_else(engine):
    """"Proposals, not trades": the loop's instructions call no helper that approves,
    places, cancels, closes, resizes, deploys or runs an arbitrary command."""
    prompt = engine.TradingLoop._build_cycle_prompt(1, 'momentum')
    assert _helpers_named(prompt) == PROMPT_MAY_CALL
    assert 'approve' not in prompt.lower()
    assert PROPOSE_HEADING in prompt                         # the third phase is headed with no number,
    assert not A_PER_CYCLE_MAXIMUM.search(prompt)            # and no other line names a per-cycle maximum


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
    assert engine.TradingLoop._state['cycle'] == 1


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


def test_a_due_cycle_makes_the_due_position_check_itself(engine):
    """Both due at once: the cycle's prompt first, word for word the message it is
    with nothing tracked, and after it what the cycle's own position check found.
    One batch is asked, and the monitor's timer restarts with the cycle's BECAUSE
    the check was made. (BUG-341: the cycle used to restart that timer and ask for
    nothing - its MONITOR phase asks for no quote of a tracked position - so with
    cycles no further apart than checks no position was ever checked.)"""
    asked = []

    class _NoQuotes:
        async def snapshots_batch(self, symbols, exchange='', currency=''):
            asked.append(symbols)
            return {'data': []}

    engine.MMRHelpers = _NoQuotes()
    asyncio.run(engine.track_position('BHP', 'LONG', 50.0, 350))
    asyncio.run(engine.start_trading_loop())
    message, found = _hook_pass(engine).inject
    assert message == engine.TradingLoop._build_cycle_prompt(1, engine.DEFAULT_CONFIG['scan_presets'][0])
    assert message.startswith('[Trading Loop] Cycle 1 ') and '[Position Monitor]' not in message
    assert found.startswith('[Position Monitor] 1 alert(s) detected:\n\nMONITORING DEGRADED: no current price for BHP')
    assert asked == [['BHP']] and engine.TradingLoop._state['last_monitor_time'] == engine.time.now


_text = st.text(alphabet='abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-', max_size=10)


@settings(max_examples=100, deadline=None)
@given(preset=st.sampled_from(['momentum', 'mean-reversion', 'breakout', 'volatile', 'gap-down', 'gap-up']),
       cycle=st.integers(min_value=1, max_value=10**6), location=_text, exchange=_text, currency=_text,
       tickers=st.lists(_text.filter(bool), max_size=6), scan_num=st.integers(min_value=1, max_value=100),
       stale=st.fixed_dictionaries({}, optional={'max_proposals_per_cycle': st.integers(min_value=0, max_value=50),
                                                 'auto_approve': st.booleans()}),
       move=st.floats(min_value=0.001, max_value=0.2))
def test_whatever_the_configuration_the_prompt_never_names_an_order_helper(
        preset, cycle, location, exchange, currency, tickers, scan_num, stale, move):
    """For every configuration, every cycle number and every preset: the message a due
    cycle puts before the model (through the hook) is the prompt as built, it
    names no helper outside the reads and `propose`, and it names no per-cycle
    maximum of proposals - also for a saved configuration that still carries a key
    decision 53 deleted, which is word for word the configuration without it. (The
    free text is at most ten characters: shorter than `MMRHelpers.` plus a name, so
    no configuration value can itself spell a helper call - or "this cycle".)"""
    engine = _frozen(load_loop_engine())
    engine.TradingLoop.config.update(location=location, exchange=exchange, currency=currency, tickers=tickers,
                                     scan_num=scan_num, position_move_pct=move, scan_presets=[preset])
    without = engine.TradingLoop._build_cycle_prompt(cycle, preset)
    engine.TradingLoop.config.update(stale)
    engine.TradingLoop._state.update(running=True, cycle=cycle - 1, last_cycle_time=0)
    (message,) = _hook_pass(engine).inject
    assert message == engine.TradingLoop._build_cycle_prompt(cycle, preset) == without
    assert _helpers_named(message) <= PROMPT_MAY_CALL
    assert PROPOSE_HEADING in message and not A_PER_CYCLE_MAXIMUM.search(message)


def test_a_configuration_that_still_carries_a_deleted_key_is_ignored_like_any_unknown_key(engine):
    """`auto_approve` and `max_proposals_per_cycle` are no keys any more. Handed to
    `start_trading_loop` they are dropped like `not_a_key`; written straight into
    the configuration (``TradingLoop.config.update(...)``, as a saved snippet of
    the old documentation does) they are read by nothing: the loop's instructions
    are word for word the same. No approval happens, and no cap is announced,
    because a key was set."""
    before = engine.TradingLoop._build_cycle_prompt(1, 'momentum')
    asyncio.run(engine.start_trading_loop(auto_approve=True, max_proposals_per_cycle=7, not_a_key=1))
    assert not {'auto_approve', 'max_proposals_per_cycle', 'not_a_key'} & set(engine.TradingLoop.config)
    assert engine.TradingLoop._build_cycle_prompt(1, 'momentum') == before
    engine.TradingLoop.config.update({'auto_approve': True, 'max_proposals_per_cycle': 7, 'not_a_key': 1})
    assert engine.TradingLoop._build_cycle_prompt(1, 'momentum') == before
    (message,) = _hook_pass(engine).inject
    assert message == before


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
    """TODAY: `start_trading_loop(scan_num=10**6)` is taken as given and the model is
    then told to ask for a million ideas. (The two keys this was first written about
    are deleted - decision 53 - and are no keys at all:
    test_a_configuration_that_still_carries_a_deleted_key_is_ignored_like_any_unknown_key.)"""
    asyncio.run(engine.start_trading_loop(scan_num=10**6))
    assert engine.TradingLoop.config['scan_num'] == 10**6             # accepted without a word
    assert 'num=1000000)' in engine.TradingLoop._build_cycle_prompt(1, 'momentum')
