"""The proposal an attempt has in hand is a LOCAL of ``AutoExecutor._submit_intent``, and None until there is one.

``_submit_intent`` binds ``proposal_id = None`` before its ``try``, so that the handler
of that ``try`` can read the local - not the intent's payload - to tell a failure that
left a proposal behind from one that never created any:

* the unit that hands a close whose proposal cannot be created to the emergency close
  (the owner's decision 47) keys on that name: no proposal id in hand;
* the repair of BUG-13 that was built with this line - an opening that fails before
  approval withdraws its proposal, only with one in hand - read it there. That repair
  was handed back to the owner and is built again on the owner's answer
  (tests/test_executor_refused_opening_proposal.py), bounded to a proposal THIS ATTEMPT
  created: the handler reads a local of its own for that (``proposed_here``), so NOTHING
  in the handler reads ``proposal_id`` today; the line is kept, under exactly this name,
  for the unit that will.

Nothing that RUNS can hold the line. The first statement inside the ``try`` binds the
name again, from a lookup in the intent's payload that cannot raise, so no handler ever
sees the first binding. With the line removed, every test that drives the executor
passed when the unit that added it was reviewed (2,186 tests in 23 files), and mutmut's
own mutant of it - ``''`` for None - is one that no test of the mutation oracle can kill.
It is therefore held where it is written: in the source of the function that runs.

NOT in the mutation oracle (pyproject.toml, [tool.mutmut]), deliberately: it could kill
no mutant there. In mutmut's rewritten copy of trader/ the function keeps its name and
its body as written, behind a trampoline, and each mutant is a renamed copy the
trampoline calls instead. This file reads the function by its name, so it reads the same
text for every mutant (checked on mutmut 3.6.0's own rewrite of the module: the rule
below holds on ``_submit_intent`` and fails on exactly one of its 620 renamed copies, the
one with ``''`` for None).
"""
import ast
import inspect
import textwrap

from trader.strategy.auto_executor import AutoExecutor

NAME = 'proposal_id'


def _tree_of(source: str) -> ast.FunctionDef:
    function, = ast.parse(textwrap.dedent(source)).body
    assert isinstance(function, ast.FunctionDef)
    return function


def _binds(statement: ast.stmt, name: str) -> bool:
    """Does ``statement``, or anything nested in it, bind ``name``?"""
    return any(isinstance(node, ast.Name) and node.id == name and isinstance(node.ctx, ast.Store)
               for node in ast.walk(statement))


def _sets_to_none(statement: ast.stmt, name: str) -> bool:
    """Is ``statement`` itself ``name = None`` (annotated or not)?"""
    if isinstance(statement, ast.Assign):
        targets = statement.targets
    elif isinstance(statement, ast.AnnAssign):
        targets = [statement.target]
    else:
        return False
    return (any(isinstance(target, ast.Name) and target.id == name for target in targets)
            and isinstance(statement.value, ast.Constant) and statement.value.value is None)


def _bound_before_the_try(function: ast.FunctionDef, name: str) -> list[ast.stmt]:
    """The statements of the function's own body, before its first ``try``, that bind
    ``name`` - themselves or in anything nested in them."""
    tries = [index for index, statement in enumerate(function.body) if isinstance(statement, ast.Try)]
    assert tries, f'{function.name} has no `try` of its own'
    return [statement for statement in function.body[:tries[0]] if _binds(statement, name)]


def _is_none_when_the_try_begins(function: ast.FunctionDef, name: str) -> bool:
    """Exactly one statement before the ``try`` binds ``name``; it is a statement of the
    function's own body (not under a condition); and what it binds is None."""
    bound = _bound_before_the_try(function, name)
    return len(bound) == 1 and _sets_to_none(bound[0], name)


def test_the_proposal_in_hand_is_a_local_named_proposal_id_and_none_when_the_try_begins():
    # The source of the code object that runs, not of a file found by name.
    function = _tree_of(inspect.getsource(AutoExecutor._submit_intent))
    assert function.name == '_submit_intent'
    assert _is_none_when_the_try_begins(function, NAME), (
        f'AutoExecutor._submit_intent must bind `{NAME} = None`, once, as a statement of its own body before its '
        f'`try`: it is what the handler of that `try` is to read to know whether this attempt has a proposal in '
        f'hand. '
        f'Bound before the `try` by: '
        f'{[ast.unparse(statement) for statement in _bound_before_the_try(function, NAME)] or "nothing"}')


def test_the_reading_tells_the_ways_the_line_can_go_missing():
    """The control of the test above, on small functions written here and read by the same
    rule: the binding as it is (annotated too) is found; removed, renamed, given another
    value, replaced by the lookup, bound a second time before the ``try``, put under a
    condition or moved into the ``try``, it is not."""
    def held(before_the_try: str, first_in_the_try: str = 'pass') -> bool:
        return _is_none_when_the_try_begins(_tree_of(f"""
            def submit(payload):
                approve_started = False
                {before_the_try}
                try:
                    {first_in_the_try}
                    proposal_id = payload.get('proposal_id')
                except Exception:
                    return approve_started, proposal_id
        """), NAME)

    assert held('proposal_id = None')
    assert held('proposal_id: Optional[int] = None')
    for wrong in ('pass',                                             # removed
                  'proposal_in_hand = None',                          # renamed
                  "proposal_id = ''",                                 # another value: mutmut's mutant
                  'proposal_id = 0',
                  'proposal_id: Optional[int]',                       # declared, not bound
                  "proposal_id = payload.get('proposal_id')",         # replaced by the lookup
                  "proposal_id = None; proposal_id = payload.get('proposal_id')",    # bound a second time
                  'if payload: proposal_id = None'):                  # under a condition
        assert not held(wrong), wrong
    assert not held('pass', first_in_the_try='proposal_id = None')   # moved into the try
