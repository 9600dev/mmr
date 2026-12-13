"""The code the approve-pipeline tests point at is still there.

The ``xfail`` reasons, docstrings and comments of the approve-pipeline tests
say WHERE a defect lives. They used to say it with line numbers -
``sdk.py:2613`` - and two integrations later every one of them pointed some
lines away from what it meant; one had come to rest on an ``except`` clause.
Nothing noticed: a number inside a string cannot fail.

They now name the function - ``sdk.py::MMR.approve`` - and this file resolves
every such name against the source. A citation can go stale only by the
function it names being renamed, moved or removed, and then it fails here,
beside the reason that needs another look.
"""
from __future__ import annotations

import ast
import pathlib
import re

import pytest

REPO = pathlib.Path(__file__).resolve().parent.parent

# The files of the approve-pipeline package and the fakes they share.
FILES = [
    'tests/approve_pipeline_fakes.py',
    'tests/invariants/test_approve_amount_sizing.py',
    'tests/invariants/test_approve_sends_what_was_reviewed.py',
    'tests/invariants/test_proposal_expiry_rule.py',
    'tests/test_approve_return_paths.py',
    'tests/test_approve_state_machine.py',
    'tests/test_approver_key_transport.py',
    'tests/test_proposal_expiry_contracts.py',
    'tests/test_propose_sizer_wiring.py',
]
_SEARCHED = ('trader', 'web', 'tests', 'scripts', 'pycron')

# `sdk.py::MMR.approve`, `web/app.py::approve`: a file, then a dotted name in it.
_CITATION = re.compile(r'(?<![\w/.])((?:\w+/)*\w+\.py)::([A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)')
# `sdk.py:2613`, `mmr_cli.py:3421-3432`: a file and a line number.
_LINE_NUMBER = re.compile(r'(?<![\w/.])(?:\w+/)*\w+\.py:\d+')


def _citations() -> list[tuple[str, str, str]]:
    found = []
    for relative in FILES:
        for file_named, name in _CITATION.findall((REPO / relative).read_text()):
            found.append((relative, file_named, name))
    return sorted(set(found))


def _the_file(named: str) -> pathlib.Path:
    """The one source file a citation names: a path from the repository root
    (``web/app.py``), or a bare file name that only one file has."""
    if '/' in named:
        assert (REPO / named).is_file(), f'{named}: no such file'
        return REPO / named
    matches = sorted(path for top in _SEARCHED for path in (REPO / top).rglob(named))
    assert len(matches) == 1, f'{named}: expected one file of that name, found {[str(m) for m in matches]}'
    return matches[0]


def _defines(path: pathlib.Path, dotted: str) -> bool:
    """Is ``dotted`` (``Class.method``, ``function``) defined in ``path``?"""
    scope = ast.parse(path.read_text()).body
    for part in dotted.split('.'):
        named = [node for node in scope
                 if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == part]
        if not named:
            return False
        scope = named[0].body
    return True


@pytest.mark.parametrize('cited_in, file_named, name', _citations(),
                         ids=[f'{file_named}::{name} in {pathlib.Path(cited_in).name}'
                              for cited_in, file_named, name in _citations()])
def test_every_function_a_reason_or_a_comment_names_is_defined_where_it_says(cited_in, file_named, name):
    path = _the_file(file_named)
    assert _defines(path, name), (
        f'{cited_in} cites {file_named}::{name}, and {path.relative_to(REPO)} defines no such function or class: '
        f'renamed, moved or removed - read the reason that names it again')


def test_the_citations_the_package_was_written_with_are_among_those_found():
    """The parametrized test above would pass with nothing to resolve. What
    the package cited when this file was written is still found (more may
    have been added since): approve, reject, propose and the review block in
    the SDK; the CLI's reject handler and its parser; the server's handler of
    an approved order; the two automated callers of approve."""
    assert {(file_named, name) for _cited_in, file_named, name in _citations()} >= {
        ('sdk.py', 'MMR.approve'), ('sdk.py', 'MMR.reject'), ('sdk.py', 'MMR.propose'),
        ('sdk.py', 'MMR.proposal_detail'),
        ('mmr_cli.py', '_handle_reject'), ('mmr_cli.py', 'build_parser'),
        ('trader_service_api.py', 'TraderServiceApi.place_expressive_order'),
        ('auto_executor.py', 'AutoExecutor._submit_intent'), ('web/app.py', 'approve'),
    }
    assert len(_citations()) >= 12, 'cited from several files'


@pytest.mark.parametrize('relative', FILES)
def test_no_file_of_the_package_cites_a_line_number(relative):
    """A line number is right on the day it is written. Name the function."""
    numbered = [(number, match.group(0))
                for number, line in enumerate((REPO / relative).read_text().splitlines(), start=1)
                for match in _LINE_NUMBER.finditer(line)]
    assert not numbered, f'{relative}: line-number citations {numbered} - cite `file.py::Class.function` instead'


def test_the_resolver_refuses_a_name_that_is_not_there():
    """The check above is only worth something if it can say no."""
    sdk = _the_file('sdk.py')
    assert sdk == REPO / 'trader' / 'sdk.py'
    assert _defines(sdk, 'MMR.approve') and _defines(sdk, 'MMR')
    assert not _defines(sdk, 'MMR.aprove') and not _defines(sdk, 'approve') and not _defines(sdk, 'MMR.approve.x')
    assert _CITATION.findall('(sdk.py::MMR.approve; web/app.py::approve) and tests/x.py::test_y.') == [
        ('sdk.py', 'MMR.approve'), ('web/app.py', 'approve'), ('tests/x.py', 'test_y')]
    assert _LINE_NUMBER.findall('sdk.py:2613-2614, mmr_cli.py:12; not sdk.py::MMR.approve, not a.py: 3') == [
        'sdk.py:2613', 'mmr_cli.py:12']
    with pytest.raises(AssertionError, match='expected one file'):
        _the_file('no_such_module_anywhere.py')
