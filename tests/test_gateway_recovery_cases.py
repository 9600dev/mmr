"""Named cases for ``trader/trading/gateway_recovery.py``.

The properties over all inputs are the spec in
``tests/invariants/test_gateway_recovery.py``. This file is the table beside
them: the incident of 2026-12-10 and each neighbouring state by name, every
verdict of the watchdog's reference model, every boundary a number sits on,
and the contract predicates fed results they must refuse (a predicate that
accepts everything checks nothing, and a mutation pass cannot tell).

(``_cases``: pytest's import mode allows one ``test_gateway_recovery.py`` in
the tree, and the spec has it.)
"""

from __future__ import annotations

import itertools

import deal
import pytest
from hypothesis import given, settings, strategies as st

from gateway_statements import BOOT, DAMAGED, NOW, OTHER_BOOT, POLICIES, statement
from trader.trading import gateway_recovery as gr
from trader.trading.gateway_recovery import (
    DOWN, LOST, NO_WATCH, OK, PARTIAL, WHY_1100, WHY_FARM_OK, WHY_FARMS, WHY_LINK, WHY_TICK,
    Assessment, Evidence, Policy, Statement, Watch,
)

_SETTINGS = settings(max_examples=200, deadline=None)

# 2026-12-10, ten minutes in: socket up, the probe answered, the 1100 602 s
# old, every farm class broken 64 s before it, the last farm OK and the last
# tick long ago.
INCIDENT = Evidence(True, True, 602.0, 666.0, 40_000.0, 660.0)


# ---------------------------------------------------------------- assess

def test_named_states():
    assert gr.assess(INCIDENT) == Assessment(LOST, 602.0, WHY_1100)
    # a closed socket: what the old connection was told is not evidence
    assert gr.assess(INCIDENT._replace(socket_connected=False)) == Assessment(DOWN, 0.0, '')
    # the gateway's internet cut: every farm broken, and no 1100 while it lasts
    assert gr.assess(INCIDENT._replace(lost_s=None)) == Assessment(OK, 0.0, '')
    # IBKR's nightly reset: a 1100 and no farm reported broken
    assert gr.assess(INCIDENT._replace(farms_s=None)) == Assessment(PARTIAL, 602.0, WHY_FARMS)
    # a silent link could not deliver the 1102 either
    assert gr.assess(INCIDENT._replace(link_answering=False)) == Assessment(PARTIAL, 602.0, WHY_LINK)
    assert gr.assess(INCIDENT._replace(link_answering=None)) == Assessment(PARTIAL, 602.0, WHY_LINK)
    # signs of life restart the count; they do not veto for ever
    assert gr.assess(INCIDENT._replace(tick_s=12.0)) == Assessment(LOST, 12.0, WHY_TICK)
    assert gr.assess(INCIDENT._replace(farm_ok_s=20.0)) == Assessment(LOST, 20.0, WHY_FARM_OK)
    assert gr.assess(INCIDENT._replace(farms_s=3.0)) == Assessment(LOST, 3.0, WHY_FARMS)
    # no farm was ever reported OK and no tick ever arrived: nothing to bound it
    assert gr.assess(INCIDENT._replace(farm_ok_s=None, tick_s=None)) == Assessment(LOST, 602.0, WHY_1100)


def test_the_silent_link_is_named_before_the_farms():
    """Both are missing: the link is the reason (nothing else can be heard)."""
    both = INCIDENT._replace(link_answering=False, farms_s=None)
    assert gr.assess(both) == Assessment(PARTIAL, 602.0, WHY_LINK)


@pytest.mark.parametrize('field', ['lost_s', 'farms_s', 'farm_ok_s', 'tick_s'])
@pytest.mark.parametrize('unreadable', [float('nan'), float('inf'), float('-inf'), -1.0, -0.001, True, 'soon'])
def test_unreadable_evidence_reads_as_just_now(field, unreadable):
    """It can only make the condition YOUNGER: never older, never an error."""
    result = gr.assess(INCIDENT._replace(**{field: unreadable}))
    assert result.state == LOST and result.held_s == 0.0
    assert result.why == {'lost_s': WHY_1100, 'farms_s': WHY_FARMS, 'farm_ok_s': WHY_FARM_OK, 'tick_s': WHY_TICK}[field]


def test_an_unreadable_1100_age_on_a_silent_link_is_partial_at_zero():
    assert gr.assess(INCIDENT._replace(lost_s=float('nan'), link_answering=False)) == Assessment(PARTIAL, 0.0, WHY_LINK)


@pytest.mark.parametrize('connected', [False, None, 1, 'yes', 0])
def test_only_the_boolean_true_is_a_connected_socket(connected):
    assert gr.assess(INCIDENT._replace(socket_connected=connected)) == Assessment(DOWN, 0.0, '')


@pytest.mark.parametrize('answering', [False, None, 1, 'yes'])
def test_only_the_boolean_true_is_an_answered_probe(answering):
    assert gr.assess(INCIDENT._replace(link_answering=answering)).state == PARTIAL


def test_whole_numbers_are_ages_too():
    assert gr.assess(Evidence(True, True, 700, 800, 900, 1000)) == Assessment(LOST, 700.0, WHY_1100)
    assert isinstance(gr.assess(Evidence(True, True, 700, 800, 900, 1000)).held_s, float)


def test_ties_name_the_1100_first_then_the_farms_then_the_farm_ok():
    """``why`` is what bounds ``held_s``; on a tie the earlier clause is named."""
    assert gr.assess(Evidence(True, True, 100.0, 100.0, 100.0, 100.0)).why == WHY_1100
    assert gr.assess(Evidence(True, True, 100.0, 50.0, 50.0, 50.0)) == Assessment(LOST, 50.0, WHY_FARMS)
    assert gr.assess(Evidence(True, True, 100.0, 80.0, 50.0, 50.0)) == Assessment(LOST, 50.0, WHY_FARM_OK)
    assert gr.assess(Evidence(True, True, 100.0, 80.0, 60.0, 59.0)) == Assessment(LOST, 59.0, WHY_TICK)
    assert gr.assess(Evidence(True, True, 100.0, 80.0, 60.0, 0.0)) == Assessment(LOST, 0.0, WHY_TICK)


def test_the_age_reader():
    assert gr._age(None) is None
    assert gr._age(0) == 0.0 and gr._age(0.0) == 0.0 and gr._age(12) == 12.0 and gr._age(12.5) == 12.5
    for unreadable in (float('nan'), float('inf'), float('-inf'), -1, -0.5, True, False, 'x', [], {}):
        assert gr._age(unreadable) == 0.0, unreadable


# ---------------------------------------------------------------- the contract of assess has teeth

@pytest.mark.parametrize('evidence,wrong', [
    (INCIDENT, Assessment(LOST, 603.0, WHY_1100)),                               # older than the 1100
    (INCIDENT._replace(tick_s=5.0), Assessment(LOST, 602.0, WHY_1100)),          # older than the last tick
    (INCIDENT._replace(farm_ok_s=5.0), Assessment(LOST, 6.0, WHY_FARM_OK)),      # older than the last farm OK
    (INCIDENT._replace(farms_s=5.0), Assessment(LOST, 6.0, WHY_FARMS)),          # older than the farms going down
    (INCIDENT._replace(link_answering=False), Assessment(LOST, 1.0, WHY_1100)),  # lost on a silent link
    (INCIDENT._replace(link_answering=None), Assessment(LOST, 1.0, WHY_1100)),
    (INCIDENT._replace(farms_s=None), Assessment(LOST, 1.0, WHY_1100)),          # lost without every farm class
    (INCIDENT, Assessment(LOST, 1.0, WHY_LINK)),                                 # a reason LOST cannot have
    (INCIDENT, Assessment(LOST, 1.0, '')),
    (INCIDENT, Assessment(LOST, -1.0, WHY_1100)),
    (INCIDENT, Assessment(LOST, float('nan'), WHY_1100)),
    (INCIDENT, Assessment(LOST, float('inf'), WHY_1100)),
    (INCIDENT, Assessment('gone', 1.0, WHY_1100)),
    (INCIDENT, Assessment(OK, 0.0, '')),                                         # a 1100 stands: not ok
    (INCIDENT, Assessment(DOWN, 0.0, '')),                                       # the socket is up: not down
    (INCIDENT, Assessment(PARTIAL, 602.0, WHY_1100)),                            # a reason PARTIAL cannot have
    (INCIDENT, Assessment(PARTIAL, 602.0, WHY_TICK)),
    (INCIDENT._replace(farms_s=None), Assessment(PARTIAL, float('nan'), WHY_FARMS)),     # held is not a number
    (INCIDENT._replace(farms_s=None), Assessment(PARTIAL, float('inf'), WHY_FARMS)),
    (INCIDENT._replace(farms_s=None), Assessment(PARTIAL, -1.0, WHY_FARMS)),
    (INCIDENT._replace(link_answering=False), Assessment(PARTIAL, float('nan'), WHY_LINK)),
    (INCIDENT._replace(farms_s=None), Assessment('gone', 602.0, WHY_FARMS)),
    (INCIDENT._replace(socket_connected=False), Assessment(LOST, 1.0, WHY_1100)),
    (INCIDENT._replace(socket_connected=False), Assessment(OK, 0.0, '')),
    (INCIDENT._replace(socket_connected=False), Assessment(DOWN, 1.0, '')),
    (INCIDENT._replace(socket_connected=False), Assessment(DOWN, 0.0, WHY_LINK)),
    (INCIDENT._replace(lost_s=None), Assessment(LOST, 1.0, WHY_FARMS)),
    (INCIDENT._replace(lost_s=None), Assessment(PARTIAL, 0.0, WHY_FARMS)),
    (INCIDENT._replace(lost_s=None), Assessment(DOWN, 0.0, '')),
    (INCIDENT._replace(lost_s=None), Assessment(OK, 1.0, '')),
    (INCIDENT._replace(lost_s=None), Assessment(OK, 0.0, WHY_1100)),
])
def test_the_assessment_contract_refuses_a_wrong_answer(evidence, wrong):
    assert gr._assessment_is_sound(evidence, wrong) is False


@pytest.mark.parametrize('evidence,right', [
    (INCIDENT, Assessment(LOST, 602.0, WHY_1100)),
    (INCIDENT, Assessment(LOST, 0.0, WHY_TICK)),                 # younger is always allowed
    (INCIDENT._replace(farm_ok_s=None, tick_s=None), Assessment(LOST, 602.0, WHY_1100)),
    (INCIDENT._replace(farms_s=None), Assessment(PARTIAL, 602.0, WHY_FARMS)),
    (INCIDENT._replace(link_answering=False), Assessment(PARTIAL, 602.0, WHY_LINK)),
    (INCIDENT._replace(socket_connected=False), Assessment(DOWN, 0.0, '')),
    (INCIDENT._replace(lost_s=None), Assessment(OK, 0.0, '')),
])
def test_the_assessment_contract_accepts_a_right_answer(evidence, right):
    assert gr._assessment_is_sound(evidence, right) is True


def test_a_broken_assess_is_stopped_by_its_contract(monkeypatch):
    """The contract runs in production: an assess that called a silent link
    LOST would raise, and the Trader's pulse reports the failure instead of
    writing the statement."""
    monkeypatch.setattr(gr, '_age', lambda value: 5.0)        # every age reads 5 s, None included
    with pytest.raises(deal.PostContractError):
        gr.assess(INCIDENT._replace(lost_s=None))             # no 1100: must be exactly OK


# ---------------------------------------------------------------- continues

def test_continues():
    assert gr.continues(570.0, 30.0, 600.0) is True
    assert gr.continues(570.0, 0.0, 570.0) is True               # an immediate second look
    assert gr.continues(570.0, 90.0, 660.0) is True              # three pulses: the limit itself
    assert gr.continues(None, 30.0, 600.0) is False              # the previous look was not LOST
    assert gr.continues(570.0, 90.5, 660.0) is False             # more than three pulses between two looks
    assert gr.continues(570.0, -1.0, 600.0) is False             # the clock went backwards
    assert gr.continues(570.0, 30.0, 12.0) is False              # something contradicted it in between
    assert gr.continues(570.0, 30.0, 569.9) is False
    assert gr.continues(0.0, 0.0, 0.0) is True
    for bad in (float('nan'), float('inf'), float('-inf'), True, 'x', None):
        if bad is not None:
            assert gr.continues(bad, 30.0, 600.0) is False, bad
        assert gr.continues(570.0, bad, 600.0) is False, bad
        assert gr.continues(570.0, 30.0, bad) is False, bad
    assert gr.continues(570, 30, 600) is True                    # whole numbers


# ---------------------------------------------------------------- the statement

def test_statement_of_named_cases():
    lost = gr.statement_of(Assessment(LOST, 602.9, WHY_1100), 'paper', BOOT, 1, 7, NOW, 600)
    assert lost == Statement('lost', 'paper', BOOT, 1, 7, NOW, NOW - 602, 602, 600)      # rounded DOWN
    partial = gr.statement_of(Assessment(PARTIAL, 120.0, WHY_FARMS), 'live', OTHER_BOOT, 0, 8, NOW, 900)
    assert partial == Statement('partial', 'live', OTHER_BOOT, 0, 8, NOW, NOW - 120, 120, 900)
    # ok / down carry no spell, no since and no held, whatever the counter is
    assert gr.statement_of(Assessment(OK, 0.0, ''), 'paper', BOOT, 5, 9, NOW, 600) == \
        Statement('ok', 'paper', BOOT, 0, 9, NOW, 0, 0, 600)
    assert gr.statement_of(Assessment(DOWN, 0.0, ''), 'paper', BOOT, 5, 10, NOW, 600) == \
        Statement('down', 'paper', BOOT, 0, 10, NOW, 0, 0, 600)
    # a held that cannot be written is clamped, never wrapped
    assert gr.statement_of(Assessment(LOST, 1e12, WHY_1100), 'paper', BOOT, 1, 1, NOW, 600).held == gr.MAX_HELD
    assert gr.statement_of(Assessment(LOST, -5.0, WHY_1100), 'paper', BOOT, 1, 1, NOW, 600).held == 0
    assert gr.statement_of(Assessment(LOST, 0.999, WHY_1100), 'paper', BOOT, 1, 1, NOW, 600).held == 0
    edge = gr.statement_of(Assessment(LOST, float(gr.MAX_HELD), WHY_1100), 'paper', BOOT, gr.MAX_SPELL, gr.MAX_SEQ,
                           gr.MAX_HELD, 60)
    assert edge == Statement('lost', 'paper', BOOT, gr.MAX_SPELL, gr.MAX_SEQ, gr.MAX_HELD, 0, gr.MAX_HELD, 60)
    top = gr.statement_of(Assessment(OK, 0.0, ''), 'paper', BOOT, 0, 1, gr.MAX_EPOCH, 86_400)
    assert top.at == gr.MAX_EPOCH and top.need == 86_400


@pytest.mark.parametrize('change', [
    dict(assessment=Assessment('gone', 0.0, '')),
    dict(assessment=Assessment(LOST, float('nan'), WHY_1100)),
    dict(assessment=Assessment(LOST, float('inf'), WHY_1100)),
    dict(mode='demo'), dict(mode='Paper'), dict(mode=''),
    dict(boot='A' * 32), dict(boot='a' * 31), dict(boot='a' * 33), dict(boot='g' * 32), dict(boot=None),
    dict(spell=0),                                    # a LOST statement needs a spell
    dict(spell=-1), dict(spell=gr.MAX_SPELL + 1),
    dict(seq=0), dict(seq=gr.MAX_SEQ + 1),
    dict(now=gr.MAX_HELD - 1), dict(now=gr.MAX_EPOCH + 1),
    dict(need_s=59), dict(need_s=86_401),
])
def test_statement_of_refuses_what_it_could_not_write(change):
    arguments = dict(assessment=Assessment(LOST, 602.0, WHY_1100), mode='paper', boot=BOOT, spell=1, seq=7, now=NOW,
                     need_s=600)
    gr.statement_of(**arguments)
    arguments.update(change)
    with pytest.raises(deal.PreContractError):
        gr.statement_of(**arguments)


def test_the_statement_is_the_line_the_design_shows():
    line = gr.render(Statement('lost', 'paper', '3f0c9a' + '0' * 26, 1, 1284, 1796924689, 1796924087, 602, 600))
    assert line == ('mmr-upstream-v1 state=lost mode=paper boot=3f0c9a00000000000000000000000000 spell=1 seq=1284 '
                    'at=1796924689 since=1796924087 held=602 need=600\n')
    ok = gr.render(Statement('ok', 'paper', '3f0c9a' + '0' * 26, 0, 1285, 1796924719, 0, 0, 600))
    assert ok == ('mmr-upstream-v1 state=ok mode=paper boot=3f0c9a00000000000000000000000000 spell=0 seq=1285 '
                  'at=1796924719 since=0 held=0 need=600\n')
    assert gr.parse(line) == Statement('lost', 'paper', '3f0c9a' + '0' * 26, 1, 1284, 1796924689, 1796924087, 602, 600)


_STATEMENTS = st.one_of(
    st.builds(lambda mode, boot, seq, at, need, state: Statement(state, mode, boot, 0, seq, at, 0, 0, need),
              st.sampled_from(gr.MODES), st.sampled_from([BOOT, OTHER_BOOT, '0123456789abcdef' * 2]),
              st.integers(1, gr.MAX_SEQ), st.integers(1, gr.MAX_EPOCH),
              st.integers(gr.NEED_MIN_S, gr.NEED_MAX_S), st.sampled_from([OK, DOWN])),
    st.builds(lambda mode, boot, spell, seq, at, held, need, state:
              Statement(state, mode, boot, spell, seq, at, at - held, held, need),
              st.sampled_from(gr.MODES), st.sampled_from([BOOT, OTHER_BOOT]), st.integers(1, gr.MAX_SPELL),
              st.integers(1, gr.MAX_SEQ), st.integers(gr.MAX_HELD, gr.MAX_EPOCH), st.integers(0, gr.MAX_HELD),
              st.integers(gr.NEED_MIN_S, gr.NEED_MAX_S), st.sampled_from([LOST, PARTIAL])),
)


@_SETTINGS
@given(_STATEMENTS)
def test_round_trip(s):
    text = gr.render(s)
    assert gr.parse(text) == s
    assert len(text) <= 201 and text.isascii() and text.count('\n') == 1


@pytest.mark.parametrize('broken', [
    Statement('gone', 'paper', BOOT, 1, 1, NOW, NOW - 5, 5, 600),
    Statement('lost', 'demo', BOOT, 1, 1, NOW, NOW - 5, 5, 600),
    Statement('lost', 'paper', 'A' * 32, 1, 1, NOW, NOW - 5, 5, 600),
    Statement('lost', 'paper', 'a' * 31, 1, 1, NOW, NOW - 5, 5, 600),
    Statement('lost', 'paper', None, 1, 1, NOW, NOW - 5, 5, 600),                 # type: ignore[arg-type]
    Statement('lost', 'paper', BOOT, 0, 1, NOW, NOW - 5, 5, 600),                 # lost with no spell
    Statement('lost', 'paper', BOOT, -1, 1, NOW, NOW - 5, 5, 600),
    Statement('lost', 'paper', BOOT, gr.MAX_SPELL + 1, 1, NOW, NOW - 5, 5, 600),
    Statement('lost', 'paper', BOOT, 1, 0, NOW, NOW - 5, 5, 600),
    Statement('lost', 'paper', BOOT, 1, gr.MAX_SEQ + 1, NOW, NOW - 5, 5, 600),
    Statement('lost', 'paper', BOOT, 1, 1, 0, 0, 0, 600),
    Statement('lost', 'paper', BOOT, 1, 1, gr.MAX_EPOCH + 1, gr.MAX_EPOCH - 4, 5, 600),
    Statement('lost', 'paper', BOOT, 1, 1, NOW, NOW - 4, 5, 600),                 # since is not at - held
    Statement('lost', 'paper', BOOT, 1, 1, NOW, 0, 5, 600),
    Statement('lost', 'paper', BOOT, 1, 1, NOW, NOW + 1, -1, 600),
    Statement('lost', 'paper', BOOT, 1, 1, NOW, NOW - gr.MAX_HELD - 1, gr.MAX_HELD + 1, 600),
    Statement('lost', 'paper', BOOT, 1, 1, 5, -5, 10, 600),                       # held longer than the epoch
    Statement('lost', 'paper', BOOT, 1, 1, NOW, NOW - 5, 5, 59),
    Statement('lost', 'paper', BOOT, 1, 1, NOW, NOW - 5, 5, 86_401),
    Statement('lost', 'paper', BOOT, True, 1, NOW, NOW - 5, 5, 600),              # a bool is not a count
    Statement('lost', 'paper', BOOT, 1, 1, NOW, NOW - 5, 5.0, 600),               # type: ignore[arg-type]
    Statement('lost', 'paper', BOOT, 1, '1', NOW, NOW - 5, 5, 600),               # type: ignore[arg-type]
    Statement('partial', 'paper', BOOT, 0, 1, NOW, NOW - 4, 5, 600),
    Statement('ok', 'paper', BOOT, 1, 1, NOW, 0, 0, 600),                         # ok with a spell
    Statement('ok', 'paper', BOOT, 0, 1, NOW, 5, 0, 600),
    Statement('ok', 'paper', BOOT, 0, 1, NOW, 0, 5, 600),
    Statement('down', 'paper', BOOT, 0, 1, NOW, NOW, 0, 600),
    Statement('down', 'paper', BOOT, 0, 1, NOW, NOW - 5, 5, 600),
])
def test_what_is_not_one_story_is_not_a_statement_and_is_never_rendered(broken):
    assert gr._is_statement(broken) is False
    with pytest.raises(deal.PreContractError):
        gr.render(broken)


@pytest.mark.parametrize('sound', [
    Statement('lost', 'paper', BOOT, 1, 1, NOW, NOW - 5, 5, 600),
    Statement('lost', 'live', BOOT, gr.MAX_SPELL, gr.MAX_SEQ, gr.MAX_EPOCH, gr.MAX_EPOCH - gr.MAX_HELD, gr.MAX_HELD, 86_400),
    Statement('lost', 'paper', BOOT, 1, 1, 5, 0, 5, 60),                          # held as long as the epoch itself
    Statement('lost', 'paper', BOOT, 1, 1, 1, 1, 0, 60),
    Statement('partial', 'paper', BOOT, 0, 1, NOW, NOW, 0, 600),                  # partial before any lost spell
    Statement('partial', 'paper', BOOT, 0, 1, gr.MAX_EPOCH, gr.MAX_EPOCH, 0, 600),  # since at the last second there is
    Statement('lost', 'paper', BOOT, 1, 1, gr.MAX_EPOCH, gr.MAX_EPOCH, 0, 600),
    Statement('partial', 'paper', BOOT, 3, 1, NOW, NOW - 5, 5, 600),
    Statement('ok', 'paper', BOOT, 0, 1, 1, 0, 0, 60),
    Statement('down', 'live', OTHER_BOOT, 0, gr.MAX_SEQ, gr.MAX_EPOCH, 0, 0, 86_400),
])
def test_what_tells_one_story_is_a_statement(sound):
    assert gr._is_statement(sound) is True
    assert gr.parse(gr.render(sound)) == sound


def test_a_thing_that_is_not_a_statement_at_all_is_not_one():
    assert gr._is_statement(None) is False                    # type: ignore[arg-type]
    assert gr._is_statement(('lost', 'paper')) is False       # type: ignore[arg-type]
    assert gr._is_statement(Statement('lost', 'paper', BOOT, None, 1, NOW, NOW - 5, 5, 600)) is False   # type: ignore[arg-type]


@pytest.mark.parametrize('name', sorted(DAMAGED))
def test_a_damaged_statement_is_nothing(name):
    """The list the sandbox runs through the script, through ``parse``."""
    assert gr.parse(DAMAGED[name]) is None


@pytest.mark.parametrize('text', [None, 0, b'mmr-upstream-v1', ['x'], statement().rstrip('\n'), '', '\n\n'])
def test_parse_reads_text_only(text):
    assert gr.parse(text) is None


@pytest.mark.parametrize('field,value,valid', [
    ('need', 60, True), ('need', 59, False), ('need', 86_400, True), ('need', 86_401, False), ('need', 99_999, False),
    ('need', 10, False), ('need', 9, False),
    ('seq', 1, True), ('seq', 0, False), ('seq', gr.MAX_SEQ, True), ('seq', gr.MAX_SEQ + 1, False),
    ('spell', 1, True), ('spell', gr.MAX_SPELL, True), ('spell', gr.MAX_SPELL + 1, False),
    ('held', 0, True), ('held', gr.MAX_HELD, True), ('held', gr.MAX_HELD + 1, False),
    ('at', gr.MAX_EPOCH, True), ('at', gr.MAX_EPOCH + 1, False),
])
def test_every_number_has_the_width_the_pattern_gives_it(field, value, valid):
    arguments = dict(seq=30, held=1300)
    arguments[field] = value
    parsed = gr.parse(statement(**arguments))
    assert (parsed is not None) is valid
    if valid:
        assert getattr(parsed, field) == value


def test_an_epoch_shorter_than_the_held_is_not_a_statement():
    # since would be negative: it cannot even be written
    assert gr.parse(statement(at=5, held=10, since=0)) is None
    assert gr.parse(statement(at=10, held=10)) == Statement('lost', 'paper', BOOT, 1, 1, 10, 0, 10, 600)


def test_the_pattern_is_anchored_by_the_reader_not_by_itself():
    """``STATEMENT_PATTERN`` carries no ^ or $ (the shell adds its own); the
    reader must match the WHOLE line."""
    line = statement()
    assert gr.parse('x' + line) is None and gr.parse(line[:-1] + 'x\n') is None
    assert not gr.STATEMENT_PATTERN.startswith('^') and not gr.STATEMENT_PATTERN.endswith('$')


# ---------------------------------------------------------------- the policy

def _unset(value):
    return '' if value is None else value


@pytest.mark.parametrize('mode,raw,arm,dual,policy,reason', POLICIES)
def test_policy_table(mode, raw, arm, dual, policy, reason):
    """The table of the design, row by row - the rows the sandbox runs through
    the script's environment."""
    assert gr.effective_policy(mode, dual == 'yes', _unset(raw), _unset(arm)) == Policy(policy, reason)


def test_a_dual_mode_flag_that_is_not_the_boolean_false_is_dual_mode():
    assert gr.effective_policy('paper', None, '', '') == Policy('off', 'dual-mode')       # type: ignore[arg-type]
    assert gr.effective_policy('paper', 0, '', '') == Policy('off', 'dual-mode')          # type: ignore[arg-type]
    assert gr.effective_policy('paper', False, '', '') == Policy('restart', 'armed')


_POLICY_DOMAIN = list(itertools.product(
    ['paper', 'live', 'both', '', 'demo', 'Paper', 'LIVE', 'live '], [False, True],
    ['', 'restart', 'report', 'off', 'Restart', ' restart', 'restart ', 'on', '1', 'true'],
    ['', '1', '0', 'yes', '1 ', ' 1', 'true', '11']))


def test_every_combination_ends_in_one_of_the_seven_reasons_and_restart_is_rare():
    restarts = set()
    for mode, dual, raw, arm in _POLICY_DOMAIN:
        result = gr.effective_policy(mode, dual, raw, arm)
        assert result in (Policy('restart', 'armed'), Policy('report', 'live-not-armed'), Policy('report', 'set-report'),
                          Policy('report', 'invalid-setting'), Policy('off', 'set-off'), Policy('off', 'dual-mode'),
                          Policy('off', 'unknown-mode')), (mode, dual, raw, arm, result)
        if result.policy == 'restart':
            restarts.add((mode, raw, arm) if mode == 'live' else (mode, raw))
    # written out: the only ways a gateway is ever armed
    assert restarts == {('paper', ''), ('paper', 'restart'), ('live', '', '1'), ('live', 'restart', '1')}


# ---------------------------------------------------------------- the watchdog's reference model: one check

def _s(**kw):
    parsed = gr.parse(statement(**kw))
    assert parsed is not None
    return parsed


COUNTING_ONE = Watch(1, BOOT, 1, 10, 1)
COUNTING_TWO = Watch(2, BOOT, 1, 20, 2)


def test_step_named_verdicts():
    step = gr.watchdog_step
    # nothing to read, or nothing readable: the count is forgotten
    assert step(COUNTING_TWO, False, None, NOW, 'paper', True) == (NO_WATCH, 'no-statement')
    assert step(COUNTING_TWO, False, _s(seq=30), NOW, 'paper', True) == (NO_WATCH, 'no-statement')
    assert step(COUNTING_TWO, True, None, NOW, 'paper', True) == (NO_WATCH, 'invalid')
    assert step(COUNTING_TWO, True, _s(seq=30, mode='live'), NOW, 'paper', True) == (NO_WATCH, 'foreign')
    assert step(COUNTING_TWO, True, _s(seq=30), NOW, 'live', True) == (NO_WATCH, 'foreign')
    assert step(COUNTING_TWO, True, _s(seq=30), None, 'paper', True) == (NO_WATCH, 'clock')
    assert step(COUNTING_TWO, True, _s(seq=30, at=NOW - 121), NOW, 'paper', True) == (NO_WATCH, 'stale')
    assert step(COUNTING_TWO, True, _s(seq=30, at=NOW + 121), NOW, 'paper', True) == (NO_WATCH, 'stale')
    assert step(COUNTING_TWO, True, _s(state='ok', seq=30), NOW, 'paper', True) == (NO_WATCH, 'says-ok')
    assert step(COUNTING_TWO, True, _s(state='down', seq=30), NOW, 'paper', True) == (NO_WATCH, 'says-down')
    assert step(COUNTING_TWO, True, _s(state='partial', seq=30), NOW, 'paper', True) == (NO_WATCH, 'says-partial')
    # one statement advancing: 1, 2, 3 - and due only at 3
    assert step(NO_WATCH, True, _s(seq=10), NOW, 'paper', True) == (COUNTING_ONE, 'counting')
    assert step(COUNTING_ONE, True, _s(seq=20), NOW, 'paper', True) == (COUNTING_TWO, 'counting')
    assert step(COUNTING_TWO, True, _s(seq=30), NOW, 'paper', True) == (Watch(3, BOOT, 1, 30, 2), 'due')
    assert step(Watch(3, BOOT, 1, 30, 2), True, _s(seq=40), NOW, 'paper', True) == (Watch(3, BOOT, 1, 40, 2), 'due')


def test_step_order_of_the_refusals():
    """As the script reads: absent, invalid, another mode, the clock, the age, the state."""
    step = gr.watchdog_step
    stale_foreign_ok = _s(state='ok', seq=30, mode='live', at=NOW - 500)
    assert step(NO_WATCH, True, stale_foreign_ok, None, 'paper', None)[1] == 'foreign'      # before the clock
    assert step(NO_WATCH, True, _s(state='ok', seq=30, at=NOW - 500), None, 'paper', None)[1] == 'clock'   # before the age
    assert step(NO_WATCH, True, _s(state='ok', seq=30, at=NOW - 500), NOW, 'paper', None)[1] == 'stale'    # before the state
    assert step(NO_WATCH, False, stale_foreign_ok, None, 'paper', None)[1] == 'no-statement'


@pytest.mark.parametrize('offset,counts', [(0, True), (120, True), (-120, True), (121, False), (-121, False),
                                           (86_400, False), (-86_400, False)])
def test_step_the_age_limit_is_120_seconds_either_way(offset, counts):
    _, verdict = gr.watchdog_step(NO_WATCH, True, _s(seq=10, at=NOW - offset), NOW, 'paper', True)
    assert verdict == ('counting' if counts else 'stale')


@pytest.mark.parametrize('clock', [None, True, False, -1, gr.MAX_EPOCH + 1, 1.5, '1800000000'])
def test_step_a_clock_that_is_not_one_counts_nothing(clock):
    assert gr.watchdog_step(COUNTING_TWO, True, _s(seq=30), clock, 'paper', True) == (NO_WATCH, 'clock')


def test_the_clock_reader():
    assert gr._is_clock(0) is True and gr._is_clock(NOW) is True and gr._is_clock(gr.MAX_EPOCH) is True
    for bad in (None, True, False, -1, gr.MAX_EPOCH + 1, 1.0, '5'):
        assert gr._is_clock(bad) is False, bad


@pytest.mark.parametrize('third', [
    dict(seq=20),                                 # not advancing: the writer is not alive
    dict(seq=19),                                 # going backwards
    dict(seq=30, boot=OTHER_BOOT),                # another process
    dict(seq=30, spell=2),                        # another spell: it was interrupted
])
def test_step_every_check_must_be_the_same_statement_advanced(third):
    after, verdict = gr.watchdog_step(COUNTING_TWO, True, _s(held=1300, **third), NOW, 'paper', True)
    assert verdict == 'counting' and after.streak == 1 and after.reach_ok == 1
    assert (after.boot, after.spell, after.seq) == (third.get('boot', BOOT), third.get('spell', 1), third['seq'])


def test_step_a_first_sighting_can_never_be_due_whatever_it_claims():
    after, verdict = gr.watchdog_step(NO_WATCH, True, _s(seq=10, held=9_000_000, need=60), NOW, 'paper', True)
    assert (after.streak, verdict) == (1, 'counting')
    after, verdict = gr.watchdog_step(after, True, _s(seq=20, held=9_000_000, need=60), NOW, 'paper', True)
    assert (after.streak, verdict) == (2, 'counting')


@pytest.mark.parametrize('held,need,due', [(599, 600, False), (600, 600, True), (601, 600, True), (59, 60, False),
                                           (60, 60, True), (700, 900, False), (900, 900, True)])
def test_step_the_threshold_is_the_one_in_the_statement(held, need, due):
    after, verdict = gr.watchdog_step(COUNTING_TWO, True, _s(seq=30, held=held, need=need), NOW, 'paper', True)
    assert verdict == ('due' if due else 'counting') and after.streak == 3        # it keeps its place


def test_step_the_reach_count():
    step = gr.watchdog_step
    assert step(NO_WATCH, True, _s(seq=10), NOW, 'paper', False)[0].reach_ok == 0
    assert step(NO_WATCH, True, _s(seq=10), NOW, 'paper', None)[0].reach_ok == 0
    assert step(NO_WATCH, True, _s(seq=10), NOW, 'paper', 1)[0].reach_ok == 0          # type: ignore[arg-type]
    # unreachable at a check: the count starts again, whatever it was
    assert step(COUNTING_TWO, True, _s(seq=30), NOW, 'paper', False) == (Watch(3, BOOT, 1, 30, 0), 'due')
    assert step(COUNTING_TWO, True, _s(seq=30), NOW, 'paper', None) == (Watch(3, BOOT, 1, 30, 0), 'due')
    # reachable again: one, not two
    assert step(Watch(3, BOOT, 1, 30, 0), True, _s(seq=40), NOW, 'paper', True)[0].reach_ok == 1
    # and never above two
    assert step(Watch(3, BOOT, 1, 40, 2), True, _s(seq=50), NOW, 'paper', True)[0].reach_ok == 2
    # a statement that starts a new count starts a new reach count
    assert step(Watch(3, BOOT, 1, 40, 2), True, _s(seq=50, spell=2), NOW, 'paper', True)[0] == Watch(1, BOOT, 2, 50, 1)


@pytest.mark.parametrize('watch', [Watch(4, BOOT, 1, 1, 0), Watch(-1, BOOT, 1, 1, 0), Watch(1, BOOT, 1, 1, 3),
                                   Watch(1, BOOT, 1, 1, -1)])
def test_step_refuses_a_memory_it_could_not_have_left(watch):
    with pytest.raises(deal.PreContractError):
        gr.watchdog_step(watch, True, _s(seq=30), NOW, 'paper', True)


@pytest.mark.parametrize('after,verdict', [
    (Watch(1, BOOT, 1, 30, 1), 'no-statement'),             # every verdict but counting / due forgets
    (Watch(1, BOOT, 1, 30, 1), 'stale'),
    (Watch(4, BOOT, 1, 30, 2), 'due'),                      # a streak above three
    (Watch(3, BOOT, 1, 30, 3), 'due'),                      # a reach count above two
    (Watch(-1, BOOT, 1, 30, 0), 'counting'),
    (Watch(3, BOOT, 1, 30, -1), 'due'),
    (Watch(1, BOOT, 1, 30, 2), 'counting'),                 # reachable more often than counted
    (Watch(0, BOOT, 1, 30, 0), 'counting'),                 # counted, with no count
    (Watch(3, OTHER_BOOT, 1, 30, 2), 'due'),                # remembers another statement than it read
    (Watch(3, BOOT, 2, 30, 2), 'due'),
    (Watch(3, BOOT, 1, 31, 2), 'due'),
    (Watch(2, BOOT, 1, 30, 2), 'due'),                      # due on two checks
])
def test_the_step_contract_refuses_a_wrong_answer(after, verdict):
    assert gr._step_is_sound(COUNTING_TWO, True, _s(seq=30), NOW, 'paper', True, (after, verdict)) is False


@pytest.mark.parametrize('watch,present,stated,now,mode,reach,result', [
    # counted without a statement, an invalid one, a foreign one, a stale one, one that is not LOST
    (COUNTING_TWO, False, dict(seq=30), NOW, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'due')),
    (COUNTING_TWO, True, None, NOW, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'due')),
    (COUNTING_TWO, True, dict(seq=30, mode='live'), NOW, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'due')),
    (COUNTING_TWO, True, dict(seq=30, at=NOW - 121), NOW, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'due')),
    (COUNTING_TWO, True, dict(seq=30, at=NOW + 121), NOW, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'due')),
    (COUNTING_TWO, True, dict(seq=30), None, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'due')),
    (COUNTING_TWO, True, dict(state='ok', seq=30), NOW, 'paper', True, (Watch(3, BOOT, 0, 30, 2), 'counting')),
    (COUNTING_TWO, True, dict(state='partial', seq=30), NOW, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'counting')),
    # a streak that did not come from the previous check
    (NO_WATCH, True, dict(seq=30), NOW, 'paper', True, (Watch(2, BOOT, 1, 30, 1), 'counting')),
    (COUNTING_ONE, True, dict(seq=30), NOW, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'due')),
    (Watch(2, OTHER_BOOT, 1, 20, 2), True, dict(seq=30), NOW, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'due')),
    (Watch(2, BOOT, 2, 20, 2), True, dict(seq=30), NOW, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'due')),
    (Watch(2, BOOT, 1, 30, 2), True, dict(seq=30), NOW, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'due')),   # frozen
    (Watch(2, BOOT, 1, 31, 2), True, dict(seq=30), NOW, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'due')),   # backwards
    # due before it is old enough
    (COUNTING_TWO, True, dict(seq=30, held=599), NOW, 'paper', True, (Watch(3, BOOT, 1, 30, 2), 'due')),
    # a reach count with no reachable probe at this check
    (COUNTING_TWO, True, dict(seq=30), NOW, 'paper', False, (Watch(3, BOOT, 1, 30, 1), 'due')),
    (COUNTING_TWO, True, dict(seq=30), NOW, 'paper', None, (Watch(3, BOOT, 1, 30, 2), 'due')),
])
def test_the_step_contract_refuses_a_count_the_evidence_does_not_support(watch, present, stated, now, mode, reach,
                                                                         result):
    read = _s(**stated) if stated is not None else None
    assert gr._step_is_sound(watch, present, read, now, mode, reach, result) is False


def test_the_step_contract_accepts_what_the_step_returns():
    for watch, kw, reach in [(NO_WATCH, dict(seq=10), True), (COUNTING_ONE, dict(seq=20), False),
                             (COUNTING_TWO, dict(seq=30), True), (COUNTING_TWO, dict(seq=30, held=5), None),
                             (COUNTING_TWO, dict(state='ok', seq=30), True)]:
        result = gr.watchdog_step(watch, True, _s(**kw), NOW, 'paper', reach)
        assert gr._step_is_sound(watch, True, _s(**kw), NOW, 'paper', reach, result) is True


# ---------------------------------------------------------------- the watchdog's reference model: the gate

def test_gate_named_verdicts_in_the_script_s_order():
    gate = gr.watchdog_gate
    assert gate('restart', False, True, 2, None, NOW) == 'restart'
    # each refusal, with everything AFTER it also wrong: the first one named wins
    assert gate('report', True, None, 0, 'junk\n', None) == 'held'
    assert gate('report', False, None, 0, 'junk\n', None) == 'reach-unknown'
    assert gate('report', False, False, 0, 'junk\n', None) == 'unreachable'
    assert gate('report', False, True, 1, 'junk\n', None) == 'settling'
    assert gate('report', False, True, 2, 'junk\n', None) == 'bad-restart-state'
    assert gate('report', False, True, 2, f'{NOW - 5}\n', None) == 'clock'
    assert gate('report', False, True, 2, f'{NOW - 5}\n', NOW) == 'cooldown'
    assert gate('report', False, True, 2, f'{NOW - 1800}\n', NOW) == 'would-restart'
    assert gate('restart', False, True, 2, f'{NOW - 1800}\n', NOW) == 'restart'


@pytest.mark.parametrize('hold', [True, None, 1, 'yes', 0])
def test_gate_a_hold_that_is_not_the_boolean_false_holds(hold):
    assert gr.watchdog_gate('restart', hold, True, 2, None, NOW) == 'held'


@pytest.mark.parametrize('reach,verdict', [(None, 'reach-unknown'), (False, 'unreachable'), (1, 'unreachable'),
                                           ('ok', 'unreachable'), (0, 'unreachable')])
def test_gate_only_the_boolean_true_is_reachable(reach, verdict):
    assert gr.watchdog_gate('restart', False, reach, 2, None, NOW) == verdict


@pytest.mark.parametrize('reach_ok,verdict', [(0, 'settling'), (1, 'settling'), (2, 'restart'), (3, 'restart')])
def test_gate_reachable_at_this_check_and_the_one_before(reach_ok, verdict):
    assert gr.watchdog_gate('restart', False, True, reach_ok, None, NOW) == verdict


@pytest.mark.parametrize('stamp,verdict', [
    (None, 'restart'),                                 # no file: never restarted
    ('0\n', 'restart'), ('0', 'restart'), ('0000\n', 'restart'),
    (f'{NOW - 1800}\n', 'restart'), (f'{NOW - 1800}', 'restart'), (f'{NOW - 1800}\n\n\n', 'restart'),
    (f'{NOW - 86_400}\n', 'restart'), ('1\n', 'restart'),
    (f'{NOW - 1799}\n', 'cooldown'), (f'{NOW}\n', 'cooldown'), (f'{NOW - 1}\n', 'cooldown'),
    (f'{NOW + 3600}\n', 'cooldown'),                   # a stamp in the future suppresses
    ('0999999999\n', 'cooldown'),                      # decimal, whatever its leading zero (now is 1_000_000_000 below)
    ('', 'bad-restart-state'), ('\n', 'bad-restart-state'), ('invalid\n', 'bad-restart-state'),
    ('-1\n', 'bad-restart-state'), ('1.5\n', 'bad-restart-state'), ('1\n2\n', 'bad-restart-state'),
    ('10000000000\n', 'bad-restart-state'), (' 5\n', 'bad-restart-state'), ('5 \n', 'bad-restart-state'),
    ('0x10\n', 'bad-restart-state'), ('1e3\n', 'bad-restart-state'), (5, 'bad-restart-state'),
    ('5X\n', 'bad-restart-state'), ('5XX', 'bad-restart-state'), ('X', 'bad-restart-state'),
])
def test_gate_the_shared_cooldown_stamp(stamp, verdict):
    now = 1_000_000_000 if stamp == '0999999999\n' else NOW
    assert gr.watchdog_gate('restart', False, True, 2, stamp, now) == verdict


@pytest.mark.parametrize('stamp,now,verdict', [
    # "never restarted" is no cooldown at ANY clock, also one that reads a few seconds after the epoch
    (None, 0, 'restart'), (None, 100, 'restart'), (None, 1799, 'restart'),
    ('0\n', 0, 'restart'), ('0\n', 100, 'restart'), ('0\n', 1799, 'restart'),
    # ... and a stamp of 1 is a stamp like any other
    ('1\n', 100, 'cooldown'), ('1\n', 1800, 'cooldown'), ('1\n', 1801, 'restart'),
    ('2\n', 1801, 'cooldown'), ('2\n', 1802, 'restart'),
])
def test_gate_zero_and_absent_mean_never_restarted_and_one_is_a_stamp(stamp, now, verdict):
    assert gr.watchdog_gate('restart', False, True, 2, stamp, now) == verdict


def test_the_stamp_reader():
    assert gr._stamp('5X') is None and gr._stamp('5X\n') is None and gr._stamp('X\n') is None
    assert gr._stamp(None) is None and gr._stamp('') is None and gr._stamp('x') is None and gr._stamp(5) is None  # type: ignore[arg-type]
    assert gr._stamp('0') == 0 and gr._stamp('5\n') == 5 and gr._stamp('0999999999\n\n') == 999_999_999
    assert gr._stamp('9999999999') == 9_999_999_999 and gr._stamp('10000000000') is None
    assert gr._stamp('5\n6') is None and gr._stamp('\n5') is None and gr._stamp('5\r\n') is None


@pytest.mark.parametrize('clock', [None, True, -1, gr.MAX_EPOCH + 1, 1.5])
def test_gate_a_clock_that_is_not_one_authorises_nothing(clock):
    assert gr.watchdog_gate('restart', False, True, 2, None, clock) == 'clock'
    assert gr.watchdog_gate('restart', False, True, 2, f'{NOW - 9000}\n', clock) == 'clock'


@pytest.mark.parametrize('policy', ['report', 'off', '', 'Restart', ' restart', 'restart ', 'RESTART'])
def test_gate_only_the_policy_restart_restarts(policy):
    assert gr.watchdog_gate(policy, False, True, 2, None, NOW) == 'would-restart'


_GATE_DOMAIN = list(itertools.product(
    ['restart', 'report', 'off', 'x'], [False, True], [True, False, None], [0, 1, 2],
    [None, '', 'x\n', '0\n', f'{NOW}\n', f'{NOW - 1799}\n', f'{NOW - 1800}\n', f'{NOW + 5}\n', '1\n2\n'],
    [None, NOW]))


def test_gate_over_every_combination_restart_needs_every_gate():
    restarts = 0
    for policy, hold, reach, reach_ok, stamp, now in _GATE_DOMAIN:
        verdict = gr.watchdog_gate(policy, hold, reach, reach_ok, stamp, now)
        allowed = (policy == 'restart' and hold is False and reach is True and reach_ok == 2 and now == NOW
                   and stamp in (None, '0\n', f'{NOW - 1800}\n'))
        assert (verdict == 'restart') is allowed, (policy, hold, reach, reach_ok, stamp, now, verdict)
        restarts += verdict == 'restart'
    assert restarts == 3                              # of 1,296 combinations
