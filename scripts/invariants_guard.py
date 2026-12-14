#!/usr/bin/env python3
"""Spec-protection guard (the "protect the spec from the agent" rule).

tests/invariants/ is the human-owned executable spec. If an agent can edit the
properties AND the implementation in one change, it can quietly weaken a
property to make its code pass and everything stays green — self-consistent
garbage. This hook refuses a commit that stages BOTH an invariants file and an
implementation file, forcing spec changes into their own separately-reviewed
commit.

Allowed together: invariants + docs/tests-config. Refused: invariants + any
trader/** implementation. Override for a genuine paired change (rare, and it
should be a deliberate human act) with:  ALLOW_INVARIANTS_IMPL=1 git commit ...

The hook has a second job. A commit that REMOVES spec lines is a revision, not
an addition, and must carry the four-point protocol from
tests/invariants/README.md in its message: the counterexample, a falsification
the reviewer can run, what is still caught, and one sentence naming what is now
allowed. Pure additions never trip it. Override:  ALLOW_SPEC_REVISION=1.

Why the message rather than a separate document: the evidence then lives in the
history beside the change it justifies, and is still there when someone asks in
a year why a property looks weaker than it reads.

WHAT COUNTS AS REMOVING A PROPERTY depends on what kind of file the spec is.

  In a TEST file a property is an assertion, a test, a property decorator or a
  generator bound, and a removed line counts when it holds one of those.

  A JUDGE is a specification that is not a test file: every Python module under
  tests/invariants/ whose name does not begin with ``test_``, which is what
  pytest collects here. Today that is ``order_paths_world.py``, the world three
  property files run in: its fake broker and account decide what those
  properties test, and of its 136 lines of code the rule for test files
  noticed 10 (BUG-454). ``execution_spec.py``, the judge of the order-placement
  path, is the second when the execution-model branch is merged; this rule was
  written for it, and what follows is said of it and holds of both. Its rules
  are ``if <condition>: verdict(...)``, the
  arithmetic the conditions are stated in, and literal tables (the rules and
  their clauses, the policy table, the list of causes). None of that looks like
  an assertion, so the heuristic above saw none of it: a rule could be deleted,
  a condition loosened or a row of the policy table dropped with no evidence
  asked for. In a judge EVERY removed line of code is a removed rule line. The
  line is classified by reading the file as it was (the committed version, by
  its tokens): a comment, a blank line and docstring prose are not code, and
  everything else is. A judge this interpreter cannot read is treated as all
  code. Changing a line is removing it: the guard cannot tell a condition that
  was tightened from one that was loosened, and does not try. New lines alone
  (a rule added, a row added) never trip it; except that the commit which
  makes a judge UNREADABLE (it can no longer be split into tokens) is asked
  for the argument, whatever it adds: nothing shows that a line of the judge
  is still code.

  WHAT GIT PRINTS IS READ AS GIT PRINTED IT (``_as_text``), in both kinds of
  file. The names of the staged files are asked for as they are (``-z``): a
  name that holds a byte outside ASCII, or a quote, is printed in quotes
  otherwise, began with neither prefix, and a file of the spec so named moved
  with the implementation unseen. And a line ends at a line feed and nowhere
  else: read in Python's text mode and cut with ``splitlines``, a removed line
  was cut at a carriage return, a form feed or a U+2028 as well, and an
  assertion after one was no part of a removed line.

  A judge is read TWICE, and a line that either reading finds is a removed
  rule line. Once off the staged patch, as the rule for test files is
  (``removed_rule_lines``). And once with no patch between: every judge of the
  commit before is compared with what is staged under its name, and a line of
  its code that is no longer there as the line of code it was, in order, is
  removed (``judges_compared``).
  The second reading is there because the first is of what git PRINTS, and
  that has been wrong twice: under ``color.ui = always`` no line began with a
  ``-``; and where git printed the lines AROUND a change (``GIT_DIFF_OPTS``,
  which overrides ``--unified``; ``diff.interHunkContext``, which fuses two
  nearby hunks) a removed line was taken for the line a few above it, and went
  unseen whenever that one was a comment or prose. The patch is now asked for
  with neither and read with the lines around a change counted; and what a
  text-conversion filter, a ``binary`` attribute or anything else keeps out of
  a patch, the second reading does not need. A judge that is renamed or
  deleted is every line of it removed, whatever it is called afterwards. (Under
  another name it is still a judge if that name is a module's and no test
  file's. Given a test file's name, or moved out of the spec, it is not: the
  commit that does that is the one that is asked for the argument.)

  A LINE THAT IS KEPT AS TEXT AND IS NO LONGER THE LINE OF CODE IT WAS is a
  removed rule line too, though git shows no line going (the review of
  2026-12-13: a condition kept between an ADDED pair of quotes, with a
  loosened copy added under it, was three insertions and no deletion, and
  nothing was asked). The second reading compares a line of code with what
  KIND of line it is where it is staged (``lost_code``): it is the line it was
  while it is still code (prose is not), and still the first line of a
  statement, a line that continues one, or a line inside a string, as it was.
  Inside a string of any kind (prose; a bytes literal or an f-string that
  stands alone; a string that is assigned) the text of a condition is text.
  After an added line that ends in a backslash a verdict is the rest of that
  line (the body of a ``lambda`` nobody calls).

  WHAT THE GUARD DOES NOT SEE, in a judge or anywhere, is WHAT AN ADDED LINE
  DOES to the lines that are kept as they were. New lines alone never trip
  the guard, by design: adding to the specification has to stay cheap. And
  added lines can undo a rule every line of which is still there, in two
  ways that are not held alike:

    * they can SWITCH IT OFF: a ``return`` above the rules of a call; a
      ``def`` line that takes the rest of a function away. That fails the
      judge's own teeth tests (``tests/invariants/test_execution_spec.py``:
      every clause of every rule has a trace that must produce it);
    * they can LOOSEN it: two lines above a condition that forgive what is
      short of it by one share (``if not more(owed, placed + 1): owed =
      placed`` above I3's). That fails NOTHING: a trace that is well inside a
      condition still produces its verdict, so the teeth tests pass, as they
      do on the same loosening made in place (which is why a CHANGED line is
      asked for the argument, whichever way it was changed).

  So what is ADDED to a judge is held by the review of the diff, line by
  line, and by the kill matrix where a seeded defect turns on what was
  loosened: not by this hook, and not by the teeth tests alone.
  ``tests/test_invariants_guard_judge_rules.py`` shows each half on the real
  judge. The teeth tests are the first line of defence for a rule that goes;
  this hook is the one that asks for the argument when a line does.

A PROPERTY FILE THAT IS RENAMED (BUG-455). pytest collects ``test_*.py`` and
nothing else (``python_files`` in pyproject.toml), so a property file could be
switched off by renaming it: ``git mv tests/invariants/test_x.py
tests/invariants/x_helper.py`` changes no line, nothing was removed and nothing
was paired with code, both stages passed, and its properties were never run
again. And one moved out of the directory in the same commit as a change under
``trader/`` passed the first stage, because git listed only its new name. So:

  * for the pairing rule a file is a file of the spec if it WAS one: the staged
    names are asked for with renames taken apart (``--no-renames``), so the
    name a file had under ``tests/invariants/`` is listed whatever it is
    called, and wherever it is, afterwards;
  * for the justification rule a test file of the spec that is renamed to a
    name pytest does not collect as one (not ``test_*.py``, or outside the
    directory) is DELETED: every property line it held is a removed line, and
    the refusal says first where it went (``renamed_out_of_collection``);
  * a rename from one ``test_*.py`` name to another, inside the spec, with no
    line changed is still no revision (the patch is asked for with renames
    found, ``--find-renames``, whatever ``diff.renames`` says: otherwise such a
    rename is every line removed on one machine and none on the next). A
    module that is no test file is a judge, and its rename is every line of it
    removed (above).

SCOPE, honestly stated: this is review hygiene, not a security control. It
enforces exactly one thing — spec and implementation do not move in the SAME
commit — so the spec change is reviewable on its own. It does not stop two
sequential commits, it does not survive `git commit --no-verify`, and
ALLOW_INVARIANTS_IMPL is settable by anything that can run git. Its value is
that weakening a property becomes a separate, visible, reviewable act rather
than a line buried in an implementation diff.
"""
from __future__ import annotations

import ast
import difflib
import io
import os
import pathlib
import re
import subprocess
import sys
import tokenize

SPEC_PREFIX = "tests/invariants/"
IMPL_PREFIX = "trader/"

# A judge: a module of the spec that is not a test file (see the docstring).
# What a test file is called here is pytest's ``python_files`` in pyproject.toml.
MODULE_SUFFIX = ".py"
TEST_PREFIX = "test_"

# The four-point protocol (tests/invariants/README.md). A commit that REMOVES
# spec lines must carry the evidence a reviewer needs, in the message, where it
# survives in the history next to the change it justifies.
PROTOCOL_MARKERS = ("Counterexample:", "Falsification:", "Still caught:",
                    "Newly allowed:")


def _as_text(printed: bytes) -> str:
    """What git printed, as text, and as git printed it: bytes that are no
    UTF-8 are read as the replacement character, and nothing is done to the
    ends of its lines. (Read in Python's text mode, a carriage return became a
    line feed on the way: a line of a file was then two lines of a patch, and
    a file was numbered otherwise than git numbers it.) A line of what git
    prints ends at a line feed and nowhere else: it is split with
    ``split("\\n")``, never with ``splitlines()``, which also ends a line at a
    form feed, a U+2028 and six more."""
    return printed.decode("utf-8", "replace")


def staged_files() -> list[str]:
    # ACMRD — the D matters. With the previous ACMR filter a staged DELETION was
    # invisible, so `git rm tests/invariants/test_x.py` plus an implementation
    # change sailed through: the single most direct way to weaken the spec was
    # the one the guard could not see, even though the policy names deletion
    # explicitly ("agents may not weaken, loosen, or DELETE a property").
    #
    # -z: a name is printed as it is, and ends at a NUL. Without it git prints a
    # name that holds a byte outside ASCII inside double quotes, with the byte
    # escaped, and such a name began with neither prefix this script knows.
    #
    # --no-renames: a file that is renamed is listed under the name it HAD as
    # well (a deletion) and not only under the one it gets (an addition). With
    # renames found, which is git's default, a property file moved out of
    # tests/invariants/ was listed under its new name alone, was no file of the
    # spec any more, and moved with the implementation unseen (BUG-455).
    out = subprocess.run(
        ["git", "diff", "--cached", "--name-only", "-z", "--no-renames",
         "--diff-filter=ACMRD"],
        capture_output=True, check=True,
    ).stdout
    return [name for name in _as_text(out).split("\0") if name]


def is_judge(path: str) -> bool:
    """Whether ``path`` is a judge-style specification: a Python module of the
    spec that is not a test file. (``test_execution_spec.py`` is a test file,
    and is held to the rule for test files. So is a module that was a judge and
    has been given a name that begins like a test's.)

    Not only ``*_spec.py``: a judge renamed to ``execution_rules.py`` is the
    same judge, and a rule that knew it by its ending lost sight of it there.
    """
    name = path.rsplit("/", 1)[-1]
    return (path.startswith(SPEC_PREFIX) and name.endswith(MODULE_SUFFIX)
            and not name.startswith(TEST_PREFIX))


def is_test_file(path: str) -> bool:
    """Whether ``path`` is a test file of the spec: a module under
    ``tests/invariants/`` that pytest collects (``python_files`` in
    pyproject.toml: ``test_*.py``; a directory under the spec is searched as
    the spec is). Under any other name, or anywhere else, its properties are
    not run as the spec's."""
    name = path.rsplit("/", 1)[-1]
    return (path.startswith(SPEC_PREFIX) and name.startswith(TEST_PREFIX)
            and name.endswith(MODULE_SUFFIX))


# What a removed line of a test file holds when it is a removed property: an
# assertion, a test, a property decorator or a generator bound.
PROPERTY_WORDS = ("assert", "def test", "@given", "@settings", "@_SETTINGS",
                  "st.", "assume(", "xfail")

NOT_COLLECTED = ("(renamed to {new}: pytest does not collect a file of that "
                 "name as a test file of the spec, so its properties would "
                 "never be run again. It is taken to be deleted, and every "
                 "property line it held to be removed)")


def staged_renames() -> list[tuple[str, str]]:
    """Every file the commit renames, as (the name it had, the name it is
    staged under). Renames are asked for explicitly (``--find-renames``):
    ``diff.renames = false`` in the caller's configuration must not decide
    whether one is seen."""
    out = subprocess.run(
        ["git", "diff", "--cached", "--name-status", "-z", "--find-renames",
         "--diff-filter=R"],
        capture_output=True, check=True,
    ).stdout
    # (-z: ``R<score>`` NUL the old name NUL the new name NUL, for each)
    fields = _as_text(out).split("\0")
    return [(fields[at + 1], fields[at + 2])
            for at in range(0, len(fields) - 2, 3) if fields[at].startswith("R")]


def renamed_out_of_collection(renames=staged_renames,
                              committed=None) -> dict[str, list[str]]:
    """Test files of the spec that the commit renames to a name pytest does
    not collect as one (not ``test_*.py``, or outside ``tests/invariants/``),
    per file under the name it HAD: where it went, and every property line it
    held (the rule for test files, asked of the committed file, since a rename
    with no line changed shows no line going).

    A rename from one test file's name to another's, inside the spec, is not
    here: what goes from the file in the same commit is read off the patch, as
    it always was. Nor is a file that held no property line: deleting it
    removes no property, and renaming it is deleting it. A file whose
    committed content cannot be had is taken to have held some.
    """
    committed = _committed if committed is None else committed
    removed: dict[str, list[str]] = {}
    for old, new in renames():
        if not is_test_file(old) or is_test_file(new):
            continue
        source = committed(old)
        lines: list[str] = []
        for line in (source or "").split("\n"):
            for body in (part.strip() for part in line.split("\r")):
                if (body and not body.startswith("#") and body not in lines
                        and any(k in body for k in PROPERTY_WORDS)):
                    lines.append(body)
        if lines or source is None:
            removed[old] = [NOT_COLLECTED.format(new=new)] + lines
    return removed


_NOT_CODE = frozenset({tokenize.COMMENT, tokenize.NL, tokenize.NEWLINE,
                       tokenize.INDENT, tokenize.DEDENT, tokenize.ENCODING,
                       tokenize.ENDMARKER})

# A carriage return that no line feed follows ends a line for Python and not
# for git (nor for ``str.split("\n")``, which is how a line is numbered here).
# A source that holds one is numbered two ways, and is read as one that cannot
# be read: by its text alone.
_LONE_CR = re.compile(r"\r(?!\n)")


def _plainly_no_code(line: str) -> bool:
    """Whether a line of a file that cannot be read, as git has it, is plainly
    no code: blank or a comment, and so is every part of it that a carriage
    return begins (which is a line of its own for Python: code after one, in a
    line that begins with ``#``, is code)."""
    return all(not part.strip() or part.strip().startswith("#")
               for part in line.split("\r"))


def _laid_out(source: str, prose_known: bool = True):
    """How ``source`` is laid out, by its tokens: (the line numbers, from 1,
    that carry code; the ones that BEGIN inside a token begun on a line before,
    which is a string; the ones a statement begins on). None if this
    interpreter cannot read it so.

    Code is every line a token is on that is neither a comment nor layout nor
    a string that stands alone as a statement (a docstring, or prose between
    statements). Which strings stand alone is read off the syntax tree. With
    ``prose_known`` false the tree is not asked for, and every string is code:
    that reading is there for a source whose GRAMMAR this interpreter is too
    old for, which it can still split into tokens.
    """
    if _LONE_CR.search(source):
        return None
    prose: set = set()
    try:
        if prose_known:
            tree = ast.parse(source)
            prose = {(node.value.lineno, node.value.col_offset)
                     for node in ast.walk(tree)
                     if isinstance(node, ast.Expr)
                     and isinstance(node.value, ast.Constant)
                     and isinstance(node.value.value, str)}
        tokens = list(tokenize.generate_tokens(io.StringIO(source).readline))
    except (SyntaxError, ValueError, tokenize.TokenError):
        return None
    code: set[int] = set()
    inside: set[int] = set()
    first: set[int] = set()
    begins = True               # the next token that is code begins a statement
    for token in tokens:
        if token.type == tokenize.NEWLINE:
            begins = True       # (the end of a statement; an NL ends none)
        if token.type in _NOT_CODE:
            continue
        if begins:
            first.add(token.start[0])
            begins = False
        inside.update(range(token.start[0] + 1, token.end[0] + 1))
        if token.type == tokenize.STRING and token.start in prose:
            continue
        code.update(range(token.start[0], token.end[0] + 1))
    return code, inside, first


def code_lines(source: str):
    """The line numbers of ``source`` (from 1) that carry code: every line a
    token is on that is neither a comment nor layout nor a string that stands
    alone as a statement (a docstring, or prose between statements).

    None if ``source`` cannot be read as Python by this interpreter. The caller
    then counts every line, which is the safe direction: the hook runs under
    whatever ``python3`` is on the path, and that may be older than the syntax
    of the file it is asked about.
    """
    laid_out = _laid_out(source)
    return None if laid_out is None else laid_out[0]


# What kind of line a line of code is. A line is the line it was only while it
# is the same kind of line: the same text inside a string is text.
STATEMENT = "the first line of a statement"
CONTINUED = "a line that continues a statement"
IN_A_STRING = "a line that begins inside a string"


def lines_of_code(source: str, prose_known: bool = True):
    """Every line of code of ``source``, in order, each as (what kind of line
    it is, its text). None if this interpreter cannot read ``source`` so (see
    ``_laid_out``)."""
    laid_out = _laid_out(source, prose_known)
    if laid_out is None:
        return None
    code, inside, first = laid_out
    lines = source.split("\n")
    if code and max(code) > len(lines):
        return None             # (numbered otherwise than by its line feeds)
    return [(IN_A_STRING if number in inside
             else STATEMENT if number in first else CONTINUED,
             lines[number - 1]) for number in sorted(code)]


def _blob(name: str):
    """A file as the repository holds it under ``name`` (``HEAD:path``: as the
    commit before has it; ``:0:path``: as it is staged), with nothing converted
    on the way. None if there is none."""
    shown = subprocess.run(["git", "cat-file", "blob", name], capture_output=True)
    return _as_text(shown.stdout) if shown.returncode == 0 else None


def _committed(path: str):
    """``path`` as HEAD has it: what the removed lines of a staged diff were
    lines of. None if it cannot be had."""
    return _blob(f"HEAD:{path}")


def _staged(path: str):
    """``path`` as the commit that is being made will have it. None if it will
    have no such file (it was deleted, or renamed away)."""
    return _blob(f":0:{path}")


def _judges_committed() -> list[str]:
    """Every judge the commit before has, by name (as git has it, from the top
    of the tree). There is none where there is no commit before."""
    listed = subprocess.run(
        ["git", "ls-tree", "-r", "-z", "--name-only", "--full-tree", "HEAD", "--",
         SPEC_PREFIX], capture_output=True)
    if listed.returncode != 0:
        return []
    names = listed.stdout.decode("utf-8", "surrogateescape").split("\0")
    return [name for name in names if name and is_judge(name)]


_HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")


def removed_rule_lines(diff: str, committed=_committed) -> dict[str, list[str]]:
    """Lines of CODE deleted from judge-style specifications, per file, as a
    staged patch shows them.

    ``diff`` is ``git diff --cached --unified=0``. It is read by its hunk
    headers, so that a removed line is known by the number it had in the
    committed file, and that number says whether it was code (``code_lines``).
    A file that was deleted is every one of its lines removed.

    A line git prints AROUND a change (it begins with a space; an empty one is
    printed as nothing at all under ``diff.suppressBlankEmpty``) is a line of
    the committed file too, and is counted. ``--unified=0`` asks for none, and
    git prints them all the same where ``GIT_DIFF_OPTS`` is set or
    ``diff.interHunkContext`` fuses two hunks; not counted, every removed line
    after one was taken for the line that many above it.

    ``left`` is how many lines of the committed file the hunk still has to
    show, removed ones and the ones around them alike (a hunk header's first
    count). While it is not zero, a line that begins with ``-`` is a removed
    line whatever else it looks like, and one that begins with a space, or is
    empty, is a line around. Added lines are lines of the new file only, and
    move nothing on.
    """
    removed: dict[str, list[str]] = {}
    known: dict[str, object] = {}
    old = ""
    number = left = 0
    for line in diff.split("\n"):       # (see ``_as_text``: at a line feed only)
        if left and line.startswith("-"):
            left -= 1
            at, number = number, number + 1
            body = line[1:].strip()
            if not is_judge(old):
                continue
            if old not in known:
                source = committed(old)
                known[old] = None if source is None else code_lines(source)
            code = known[old]
            if code is None:
                # (a file that cannot be read as it was: all of it is code but
                # what is plainly a blank line or a comment)
                if not _plainly_no_code(line[1:]):
                    removed.setdefault(old, []).append(body)
            elif at in code:
                removed.setdefault(old, []).append(body or BLANK)
        elif left and (line.startswith(" ") or not line):
            left -= 1           # a line around the change: a line of the committed file too
            number += 1
        elif line.startswith("--- "):
            old = line[6:] if line.startswith("--- a/") else ""
        elif line.startswith("@@"):
            hunk = _HUNK.match(line)
            if hunk:
                number = int(hunk.group(1))
                left = int(hunk.group(2) or 1)
        elif line.startswith("diff --git "):
            old = ""
            left = 0
    return removed


BLANK = "(a blank line inside a string that is code)"
UNREADABLE = ("(as it is staged, this file cannot be split into tokens by this "
              "interpreter: an unfinished string or bracket, or a carriage "
              "return that no line feed follows. Nothing shows that a line of "
              "its code is still one, so every line is taken to be gone)")


def lost_code(old: str, new) -> list[str]:
    """The lines of code of ``old`` (a judge as it was committed) that ``new``
    (the same file as it is staged; None: there is none) no longer has.

    Nothing is lost exactly when every line of code of ``old`` is still a line
    of code of ``new``, the same KIND of line, in the same order: whatever was
    added between them, and whatever became of the comments and the prose.
    That is asked of the two texts themselves and of no patch, so it does not
    depend on what git is configured to print, or on which of two equal lines
    a diff calls the one that went. Where it is not so, the lines that are
    named are the ones a line-by-line comparison leaves without a partner.

    "Still a line of CODE, and the same kind of line" is the review of
    2026-12-13. A line was looked for among ALL the lines of ``new``, its
    prose included, so a condition that was kept as text between an added
    pair of quotes, with a loosened copy added under it, was "still there":
    three insertions, no deletion, and nothing asked. A line of code is the
    line it was while it is code where it is staged (not a comment, not
    prose) and the kind of line it was (``lines_of_code``): the first line of
    a statement, a line that continues one, or a line inside a string. So the
    same text is no longer the line when it has become prose; the inside of a
    string of any kind (a bytes literal, an f-string, a string that is
    assigned: each of them is code, and none is the statement that was
    there); or the continuation of a line that was added above it and ends in
    a backslash (a ``lambda:`` so continued above a verdict makes the verdict
    the body of a function nobody calls).

    Each of the two is read as well as this interpreter can read BOTH: with
    its prose known; failing that by its tokens alone, where every string is
    code (a judge whose grammar is newer than the interpreter's); failing
    that, where ``old`` cannot be split into tokens at all, by its text alone
    (every line that is not blank and no comment, looked for among the lines
    of ``new``: all that was ever asked of a judge that cannot be read, and
    there a line kept as text is not seen). A judge that could be read as it
    was committed and cannot be split into tokens as it is staged has shown
    nothing: every line of its code is lost, and the first thing that is
    named says why (``UNREADABLE``). The commit that makes a judge unreadable
    is the one that is asked for the argument.
    """
    if new == old:
        return []
    best = was = now = None     # (best: ``old`` as well as it can be read)
    for prose_known in (True, False):
        was = lines_of_code(old, prose_known)
        best = was if best is None else best
        now = [] if new is None else lines_of_code(new, prose_known)
        if was is not None and now is not None:
            break
    else:
        if best is None:        # ``old`` cannot be read at all: by its text
            was = [(None, line) for line in old.split("\n")
                   if not _plainly_no_code(line)]
            now = [] if new is None else [(None, line)
                                          for line in new.split("\n")]
            if now and not now[-1][1]:
                now.pop()       # (what follows the last newline is no line)
        else:                   # ``new`` cannot: nothing shows a line is kept
            return [UNREADABLE] + [text.strip() or BLANK for _kind, text in best]
    rest = iter(now)
    if all(line in rest for line in was):
        return []
    still: set[int] = set()
    matcher = difflib.SequenceMatcher(None, was, now, autojunk=False)
    for block in matcher.get_matching_blocks():
        still.update(range(block.a, block.a + block.size))
    return [text.strip() or BLANK
            for index, (_kind, text) in enumerate(was) if index not in still]


def judges_compared(judges=_judges_committed, committed=_committed,
                    staged=_staged) -> dict[str, list[str]]:
    """Lines of CODE that the commit being made takes out of the judges the
    commit before has, per file: each judge as it was, against what is staged
    under its name (``lost_code``). No patch is read. A judge that is staged
    under no name of its own any more, deleted or renamed, has lost every
    line."""
    removed: dict[str, list[str]] = {}
    for path in judges():
        old = committed(path)
        if old is None:
            continue
        lost = lost_code(old, staged(path))
        if lost:
            removed[path] = lost
    return removed


# What git is asked for, so that the patch is the one this script reads
# whatever the caller's git is configured to print: no lines around a change,
# and no two hunks fused over the lines between them; no colour (``color.ui =
# always`` put an escape code before every ``-``, and nothing was seen at
# all); no external diff driver and no text-conversion filter (either can print
# anything, or nothing); every file as text (a ``binary`` or ``-diff``
# attribute prints "Binary files differ" and no line); the ``a/`` and ``b/``
# prefixes the headers are read by; and renames found (git's default, and
# ``diff.renames = false`` turns it off: a property file renamed from one
# ``test_*.py`` name to another with no line changed was then every line of it
# removed on that machine, and no line anywhere else).
AS_IT_IS_READ = ("--unified=0", "--inter-hunk-context=0", "--no-color",
                 "--no-ext-diff", "--no-textconv", "--text", "--src-prefix=a/",
                 "--dst-prefix=b/", "--find-renames")

# Two variables change what ``git diff`` prints whatever it is asked on the
# command line: GIT_DIFF_OPTS takes precedence over --unified, and
# GIT_EXTERNAL_DIFF names another program. git is not handed either. (Every
# other GIT_ variable a hook inherits says WHICH index and repository the
# commit is of, and is handed on.)
NOT_HANDED_ON = ("GIT_DIFF_OPTS", "GIT_EXTERNAL_DIFF")


def staged_patch() -> str:
    """The staged change to the spec, as this script reads a patch. (Bytes that
    are no text are read as the replacement character: with every file printed
    as text, what a real binary file prints must not stop the hook.)"""
    environment = {name: value for name, value in os.environ.items()
                   if name not in NOT_HANDED_ON}
    return _as_text(subprocess.run(
        ["git", "diff", "--cached", *AS_IT_IS_READ, "--", SPEC_PREFIX],
        capture_output=True, check=True, env=environment,
    ).stdout)


def removed_spec_lines() -> dict[str, list[str]]:
    """Substantive lines deleted from spec files, per file.

    Comments, blank lines and docstring prose are ignored: rewording a rationale
    is not revising a property. What counts is losing an assertion, a test, a
    property decorator, or a generator bound; and, in a judge-style
    specification, losing any line of code (``removed_rule_lines``, and
    ``judges_compared`` for what no patch shows).
    """
    out = staged_patch()
    removed: dict[str, list[str]] = {}
    current = ""
    for line in out.split("\n"):        # (see ``_as_text``: at a line feed only)
        if line.startswith("+++ b/"):
            current = line[6:]
        elif line.startswith("-") and not line.startswith("---"):
            # (What a carriage return begins inside a line of git's is a line
            # of its own for Python: each is read as one. A file whose lines
            # END with one alone is a single line for git, and all of it is
            # read here.)
            for body in (part.strip() for part in line[1:].split("\r")):
                if not body or body.startswith("#"):
                    continue
                if any(k in body for k in PROPERTY_WORDS):
                    removed.setdefault(current, []).append(body)
    # A test file that is renamed to a name pytest does not collect is deleted
    # (BUG-455): where it went is said first, under the name it had.
    for path, lines in renamed_out_of_collection().items():
        seen = removed.get(path, [])
        removed[path] = lines + [body for body in seen if body not in lines]
    # The judges, in passes of their own: the rule of the loop above is what it
    # was before there was a second one (it is now shown what a text-conversion
    # filter or a binary attribute kept from it), and these only add. A judge is
    # read twice (see the docstring of this script): off the patch, and with no
    # patch between. What either finds is removed.
    for found in (removed_rule_lines(out), judges_compared()):
        for path, lines in found.items():
            seen = removed.setdefault(path, [])
            seen.extend(body for body in lines if body not in seen)
            if UNREADABLE in seen:      # (why the rest is named: said first)
                seen.remove(UNREADABLE)
                seen.insert(0, UNREADABLE)
    return removed


def check_revision_evidence(message_path: str) -> int:
    """commit-msg stage: a REVISION (spec lines removed) must carry its
    evidence. A pure ADDITION never trips this — adding properties is always
    allowed and always cheap to review. Only taking one away needs the
    argument, because that is the act the guard exists to make visible."""
    if os.environ.get("ALLOW_INVARIANTS_IMPL") == "1":
        return 0
    removed = removed_spec_lines()
    if removed and os.environ.get("ALLOW_SPEC_REVISION") != "1":
        # The message file is handed to us by git at the commit-msg stage. It
        # is NOT readable at pre-commit: git writes COMMIT_EDITMSG after
        # pre-commit hooks run, so a pre-commit check of the message reads a
        # STALE one from a previous commit. This guard did exactly that on its
        # first real use and rejected a compliant message. Hence the split.
        message = pathlib.Path(message_path).read_text()
        missing = [m for m in PROTOCOL_MARKERS if m not in message]
        if missing:
            print("spec-protection guard FAILED — this commit REMOVES properties "
                  "from the human-owned spec:\n", file=sys.stderr)
            for path, lines in removed.items():
                for ln in lines[:4]:
                    print(f"  {path}: {ln}", file=sys.stderr)
                if len(lines) > 4:
                    print(f"  {path}: ... and {len(lines) - 4} more lines",
                          file=sys.stderr)
            if any(is_judge(path) for path in removed):
                print("\n(In a judge-style specification every removed line of "
                      "code is a removed rule line, a changed line included; and "
                      "a judge that is renamed or deleted is every line of it "
                      "removed. So is a line that is still there as text and is "
                      "no longer the line of code it was: prose now, or the "
                      "inside of a string, or the continuation of another line. "
                      "See this script's docstring.)", file=sys.stderr)
            print("\nRevising a property requires the four-point protocol "
                  "(tests/invariants/README.md). The commit message is missing:",
                  file=sys.stderr)
            for m in missing:
                print(f"  {m}", file=sys.stderr)
            print("\nSupply all four. Point 4 is the one a reviewer judges: state "
                  "in one sentence what is now allowed that was not. If you cannot "
                  "produce point 2 (a falsification the reviewer can RUN), this is "
                  "not a revision, it is a weakening, and the answer is to fix the "
                  "implementation instead.\n"
                  "Deliberate override: ALLOW_SPEC_REVISION=1 git commit ...",
                  file=sys.stderr)
            return 1
    return 0


def check_spec_impl_separation() -> int:
    """pre-commit stage: spec and implementation may not move together."""
    if os.environ.get("ALLOW_INVARIANTS_IMPL") == "1":
        return 0
    files = staged_files()
    spec = [f for f in files if f.startswith(SPEC_PREFIX)]
    impl = [f for f in files if f.startswith(IMPL_PREFIX)]
    if spec and impl:
        print("spec-protection guard FAILED — this commit stages BOTH the "
              "human-owned invariants spec and implementation:\n", file=sys.stderr)
        for f in spec:
            print(f"  spec:  {f}", file=sys.stderr)
        for f in impl:
            print(f"  impl:  {f}", file=sys.stderr)
        print("\nSplit them: commit the implementation, then the spec change on "
              "its own so a property can't be silently weakened to pass code in "
              "the same breath. Deliberate paired change: ALLOW_INVARIANTS_IMPL=1 "
              "git commit ...", file=sys.stderr)
        return 1
    return 0


def main(argv: list[str]) -> int:
    # git hands the message file to a commit-msg hook as argv[1]. With no
    # argument we are at pre-commit, where the message does not exist yet.
    if len(argv) > 1:
        return check_revision_evidence(argv[1])
    return check_spec_impl_separation()


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
