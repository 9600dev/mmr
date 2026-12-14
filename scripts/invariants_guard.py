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

WHAT GIT PRINTS IS READ AS GIT PRINTED IT (``_as_text``), whatever the
caller's git is set to print for people. The names of the staged files are
asked for as they are (``-z``): a name that holds a byte outside ASCII, a quote
or a backslash is printed in quotes otherwise, began with neither prefix, and a
file of the spec so named moved with the implementation unseen. The patch is
asked for in a fixed form (``AS_IT_IS_READ``): under ``color.ui = always`` an
escape code stood before every ``-`` and nothing was a removed line; an
external diff tool or a text-conversion filter can print anything, or nothing;
a ``binary`` attribute prints "Binary files differ" and no line. And a line
ends at a line feed and nowhere else: read in Python's text mode and cut with
``splitlines``, a removed line was cut at a carriage return, a form feed or a
U+2028 as well, and an assertion after one was no part of a removed line.

SCOPE, honestly stated: this is review hygiene, not a security control. It
enforces exactly one thing — spec and implementation do not move in the SAME
commit — so the spec change is reviewable on its own. It does not stop two
sequential commits, it does not survive `git commit --no-verify`, and
ALLOW_INVARIANTS_IMPL is settable by anything that can run git. Its value is
that weakening a property becomes a separate, visible, reviewable act rather
than a line buried in an implementation diff.
"""
from __future__ import annotations

import os
import pathlib
import subprocess
import sys

SPEC_PREFIX = "tests/invariants/"
IMPL_PREFIX = "trader/"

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
    out = subprocess.run(
        ["git", "diff", "--cached", "--name-only", "-z", "--diff-filter=ACMRD"],
        capture_output=True, check=True,
    ).stdout
    return [name for name in _as_text(out).split("\0") if name]


# What git is asked for, so that the patch is the one this script reads
# whatever the caller's git is configured to print: no lines around a change,
# and no two hunks fused over the lines between them; no colour (``color.ui =
# always`` put an escape code before every ``-``, and nothing was seen at
# all); no external diff driver and no text-conversion filter (either can print
# anything, or nothing); every file as text (a ``binary`` or ``-diff``
# attribute prints "Binary files differ" and no line); and the ``a/`` and
# ``b/`` prefixes the headers are read by.
AS_IT_IS_READ = ("--unified=0", "--inter-hunk-context=0", "--no-color",
                 "--no-ext-diff", "--no-textconv", "--text", "--src-prefix=a/",
                 "--dst-prefix=b/")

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
    property decorator, or a generator bound.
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
                if any(k in body for k in
                       ("assert", "def test", "@given", "@settings",
                        "@_SETTINGS", "st.", "assume(", "xfail")):
                    removed.setdefault(current, []).append(body)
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
