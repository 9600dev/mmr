"""How the role string is read (the normalisation half of the role gate; G01 / G80).

``_role_allows`` reads ``MMR_ROLE`` as ``(value or 'operator').strip().lower()``.
Three things follow, and until this file nothing asserted any of them:

* a role keeps its restrictions however it is spelt - `Proposer`, ` PROPOSER `,
  a trailing newline from a shell here-doc. Reading the name case-sensitively
  would make `MMR_ROLE=Proposer` an operator;
* unset and empty mean operator (the default, unrestricted);
* every other string - a typo, a role that does not exist, only blanks - is
  refused EVERYTHING. An unknown role must never fall through to operator.

WHICH commands a known role is refused is not this file's subject: every statement
here compares a spelling with the canonical one, over every (command, sub-action)
of the real parser, so it holds whatever the matrix says.
"""
from __future__ import annotations

import pytest
from hypothesis import assume, given, settings
from hypothesis import strategies as st

import trader.mmr_cli as cli
from agent_surface_harness import (PARSER, RecordingSdk, cli_rows, environment,  # noqa: F401 (fixtures)
                                   no_role_from_the_shell, nothing_leaves_the_process, run_mmr)

KNOWN = ('operator', 'proposer', 'approver')
ROWS = [(row, PARSER.parse_args(list(row.argv))) for row in cli_rows()]


def _verdicts(role_value) -> tuple:
    """Refused or not, for every row of the parser, with MMR_ROLE as given (None: unset)."""
    with environment(MMR_ROLE=role_value):
        return tuple(cli._role_allows(row.command, args) is not None for row, args in ROWS)


CANONICAL = {role: _verdicts(role) for role in KNOWN}


def test_the_canonical_roles_differ_so_the_comparisons_below_mean_something():
    assert not any(CANONICAL['operator'])
    assert any(CANONICAL['proposer']) and any(CANONICAL['approver'])
    assert CANONICAL['proposer'] != CANONICAL['approver']


@pytest.mark.parametrize('role', KNOWN)
@pytest.mark.parametrize('spell', [
    str.upper, str.capitalize, str.swapcase,
    lambda role: ' ' + role, lambda role: role + ' ', lambda role: '\t' + role.upper() + '\n',
    lambda role: role[:3].upper() + role[3:], lambda role: f'  {role.title()}  ',
], ids=['UPPER', 'Capitalised', 'sWAPPED', 'leading blank', 'trailing blank', 'tab UPPER newline',
        'MIXed', 'padded Title'])
def test_a_role_is_the_same_role_however_it_is_spelt(role, spell):
    """Exhaustive over the parser: the spelling refuses exactly the rows the canonical
    name refuses. (`Proposer` read as operator would approve.)"""
    assert _verdicts(spell(role)) == CANONICAL[role]


_BLANKS = st.text(alphabet=' \t\n\r\x0b\x0c', max_size=4)


@settings(max_examples=150, deadline=None)
@given(role=st.sampled_from(KNOWN), data=st.data(), before=_BLANKS, after=_BLANKS)
def test_case_and_surrounding_blanks_never_change_a_role(role, data, before, after):
    cased = ''.join(data.draw(st.sampled_from((letter.lower(), letter.upper()))) for letter in role)
    assert _verdicts(before + cased + after) == CANONICAL[role]


@pytest.mark.parametrize('value', [None, ''], ids=['unset', 'empty'])
def test_no_role_is_the_operator(value):
    assert _verdicts(value) == CANONICAL['operator']


# A role name a person might type that names no role: an environment value cannot
# hold a NUL; everything else printable is fair.
_role_text = st.text(alphabet=st.characters(blacklist_characters='\x00', blacklist_categories=('Cs',)),
                     min_size=1, max_size=12)


@settings(max_examples=200, deadline=None)
@given(value=st.one_of(_role_text,
                       st.sampled_from(['intern', 'admin', 'root', 'operators', 'proposer2', 'approver,proposer',
                                        'pro poser', 'operator;', 'none', 'null', '0', ' ', '\t', 'OPERATOR.'])))
def test_a_string_that_names_no_role_is_refused_everything(value):
    """Fail closed: for EVERY command, including the reads. This is what stops a
    mistyped role from being the unrestricted one."""
    assume(value.strip().lower() not in KNOWN)
    assert all(_verdicts(value)), f'MMR_ROLE={value!r} was allowed something'


def test_a_refusal_names_the_role_it_understood():
    with environment(MMR_ROLE='  Proposer\n'):
        reason = cli._role_allows('approve', PARSER.parse_args(['approve', '3']))
    assert reason is not None and 'MMR_ROLE=proposer' in reason
    with environment(MMR_ROLE='Intern'):
        reason = cli._role_allows('portfolio', PARSER.parse_args(['portfolio']))
    assert reason is not None and "'intern'" in reason and 'not a recognized role' in reason


@pytest.mark.parametrize('role,argv,capability', [
    (' Proposer ', ['approve', '3'], 'approve'),
    ('PROPOSER', ['buy', 'BHP', '--market', '--quantity', '300', '--exchange', 'ASX', '--currency', 'AUD'], 'buy'),
    ('Approver\n', ['propose', 'BHP', 'BUY', '--limit', '41.5', '--quantity', '300'], 'propose'),
    ('aPPROVER', ['sell', 'BHP', '--limit', '44', '--quantity', '300'], 'sell'),
    ('Operator ', ['cancel-all'], None),
], ids=lambda value: value if isinstance(value, str) or value is None else value[0])
def test_the_spelling_reaches_dispatch_the_same_way(role, argv, capability):
    """Through the real main() and dispatch: the refused command reaches nothing, and
    an operator by any spelling is not refused."""
    sdk = RecordingSdk()
    result = run_mmr(argv, sdk, environ={'MMR_ROLE': role})
    if capability is None:
        assert sdk.made('cancel_all') and 'Refused by role policy' not in result.text
    else:
        assert sdk.acted == [] and 'Refused by role policy' in result.text and result.returncode == 1


@pytest.mark.parametrize('value', ['ｐroposer', 'ΟPERATOR', 'operatοr', 'opera tor', 'operator!'],
                         ids=['full-width p', 'Greek capital omicron', 'Greek small omicron', 'inner blank',
                              'trailing punctuation'])
def test_a_lookalike_of_operator_is_not_the_operator(value):
    """Stripping blanks and lower-casing is the whole normalisation. A name that only
    LOOKS like a role is unknown, and so refused everything - never matched to the
    unrestricted one."""
    assert all(_verdicts(value))
