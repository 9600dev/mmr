#!/usr/bin/env python3
"""Refuse the operator's private values in a commit, a commit message and a push.

This repository is public. Account numbers of the operator's broker accounts
reached tracked files and commit messages through fixtures and prose. This
guard refuses them from here on, in the three places a value can leave the
machine:

    staged     every line the staged change ADDS (and the paths it adds)
    message    the commit message git is about to record
    pre-push   every commit reachable from what is pushed: the lines it adds,
               its message and author fields, and an annotated tag's text

The values it looks for are NOT in the repository. They are read from a local
file outside the checkout, one value per line:

    ~/.config/mmr-private/account_numbers.txt      (MMR_PRIVATE_VALUES_FILE moves it)

    # a comment
    <a value>
    paper account<TAB><a value>        the text after the last tab is the value

Where that file does not exist the guard says that it is NOT ARMED and lets
the operation through: a clone that has no such list has nothing to refuse. A
list that exists and cannot be used (unreadable, or an entry too short to be
searched for) refuses, because a guard that silently checks nothing reads
exactly like one that found nothing.

A value that is found is never printed: a refusal names the file and line, or
the commit, and the line of the LIST the value is on.

Only ADDED lines count in a staged change, so the commit that takes a value
out of a file is not refused for the line it removes. A push is judged on its
whole history, like the dotenv guard: a value removed at the branch tip is
still published by the commit that added it.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys


DEFAULT_LIST = "~/.config/mmr-private/account_numbers.txt"
LIST_ENV = "MMR_PRIVATE_VALUES_FILE"
# Shorter than this and a value would be found in ordinary text (a year, a
# port, a line number); the list is refused instead of half-used.
MIN_VALUE_BYTES = 6
MAX_FINDINGS_SHOWN = 20
# `git commit -v` appends the diff below this line and git cuts it off again;
# the removed lines of that diff are not part of the message.
SCISSORS = re.compile(rb"^.{1,8} -{24} >8 -{24}\s*$")
RECORD = b"\x00\x01mmr-private-values-guard "
HUNK = re.compile(rb"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")
OBJECT_ID = re.compile(rb"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}")


class GuardError(RuntimeError):
    """The check could not be made; the operation is refused."""


class Value:
    """One entry of the local list. `needle` is never printed."""

    def __init__(self, needle: bytes, list_line: int):
        self.needle = needle
        self.list_line = list_line


def git(*args: str, data: bytes | None = None) -> bytes:
    result = subprocess.run(
        ["git", "--no-replace-objects", *args],
        input=data, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False,
    )
    if result.returncode:
        raise GuardError(f"git {args[0]} failed; what is leaving could not be read.")
    return result.stdout


def list_path() -> tuple[str, str]:
    """(the path to open, the path as it is shown)."""
    configured = os.environ.get(LIST_ENV, "")
    if configured:
        return os.path.expanduser(configured), configured
    return os.path.expanduser(DEFAULT_LIST), DEFAULT_LIST


def load_values() -> list[Value] | None:
    """The list's entries; None when there is no list (the guard is not armed)."""
    path, shown = list_path()
    if not os.path.lexists(path):
        return None
    try:
        with open(path, "rb") as handle:
            raw = handle.read()
    except OSError as exc:
        raise GuardError(
            f"the local list {shown} exists and could not be read ({type(exc).__name__}).") from None
    values = []
    for number, line in enumerate(raw.split(b"\n"), start=1):
        text = line.strip()
        if not text or text.startswith(b"#"):
            continue
        needle = text.rsplit(b"\t", 1)[-1].strip().lower()
        if len(needle) < MIN_VALUE_BYTES:
            raise GuardError(
                f"line {number} of the local list {shown} holds a value shorter than "
                f"{MIN_VALUE_BYTES} characters; it cannot be searched for without refusing ordinary text.")
        values.append(Value(needle, number))
    return values


def hits(text: bytes, values: list[Value]) -> list[int]:
    """The list lines of every value found in `text` (compared without case)."""
    lowered = text.lower()
    return [value.list_line for value in values if value.needle in lowered]


def added_line_findings(patch: bytes, values: list[Value]) -> list[tuple[str, list[int]]]:
    """Findings in the '+' lines of unified-diff text: (where, list lines)."""
    if not hits(patch, values):
        return []
    findings = []
    path, line_number = "?", 0
    for line in patch.split(b"\n"):
        if line.startswith(b"+++ "):
            path = os.fsdecode(line[4:]).removeprefix("b/")
            found = hits(line, values)  # the path itself
            if found:
                path = "<a path that is not shown: the value is in it>"
                findings.append((f"{path} (in the path)", found))
            continue
        hunk = HUNK.match(line)
        if hunk:
            line_number = int(hunk.group(1))
            continue
        if line.startswith(b"+"):
            found = hits(line, values)
            if found:
                findings.append((f"{path}:{line_number}", found))
            line_number += 1
    return findings


DIFF_OPTIONS = ("--text", "--no-renames", "--no-ext-diff", "--no-textconv", "--no-color", "-U0")


def check_staged(values: list[Value]) -> list[tuple[str, list[int]]]:
    return added_line_findings(git("diff", "--cached", *DIFF_OPTIONS), values)


def message_text(raw: bytes) -> bytes:
    kept = []
    for line in raw.split(b"\n"):
        if SCISSORS.match(line):
            break
        kept.append(line)
    return b"\n".join(kept)


def check_message(path: str, values: list[Value]) -> list[tuple[str, list[int]]]:
    try:
        with open(path, "rb") as handle:
            raw = handle.read()
    except OSError as exc:
        raise GuardError(f"the commit message could not be read ({type(exc).__name__}).") from None
    found = hits(message_text(raw), values)
    return [("the commit message", found)] if found else []


def pushed_objects(raw: bytes) -> list[bytes]:
    """The local object of every ref update on the pre-push hook's stdin."""
    objects = []
    for line in raw.splitlines():
        fields = line.split()
        if len(fields) != 4:
            raise GuardError("malformed pre-push ref update; refusing to push.")
        local_oid, remote_oid = fields[1], fields[3]
        if not all(OBJECT_ID.fullmatch(oid) for oid in (local_oid, remote_oid)):
            raise GuardError("malformed pre-push object id; refusing to push.")
        if set(local_oid) == {ord("0")}:
            continue  # Deleting a remote ref sends nothing.
        objects.append(local_oid)
    return objects


def tag_findings(oid: bytes, values: list[Value]) -> list[tuple[str, list[int]]]:
    """An annotated tag's own text is pushed with it; peel and read each layer."""
    findings = []
    for _ in range(16):
        if git("cat-file", "-t", oid.decode("ascii")).strip() != b"tag":
            break
        body = git("cat-file", "tag", oid.decode("ascii"))
        found = hits(body, values)
        if found:
            findings.append((f"tag object {oid.decode('ascii')[:12]} (its name or message)", found))
        target = re.match(rb"object ([0-9a-fA-F]+)\n", body)
        if not target:
            raise GuardError("a pushed tag could not be read; refusing to push.")
        oid = target.group(1)
    return findings


def check_push(raw: bytes, values: list[Value]) -> list[tuple[str, list[int]]]:
    findings = []
    found = hits(raw, values)
    if found:
        findings.append(("a pushed ref's name", found))
    objects = pushed_objects(raw)
    if not objects:
        return findings
    tips = set()
    for oid in objects:
        findings.extend(tag_findings(oid, values))
        commit = git("rev-parse", "--verify", oid.decode("ascii") + "^{commit}")
        tips.add(commit.strip().decode("ascii"))
    if git("rev-parse", "--is-shallow-repository").strip() == b"true":
        raise GuardError("full history is required for the private-values guard; unshallow before pushing.")
    revisions = ("\n".join(sorted(tips)) + "\n").encode("ascii")
    marker = "%x00%x01mmr-private-values-guard %H%n"

    # Messages and the author / committer fields of every commit.
    described = git("log", "--format=" + marker + "%an%n%ae%n%cn%n%ce%n%B", "--stdin", data=revisions)
    for record in described.split(RECORD)[1:]:
        found = hits(record[record.index(b"\n"):], values)
        if found:
            findings.append((f"commit {record[:12].decode('ascii')}: its message or author fields", found))

    # Every line every commit adds. A value deleted at the tip is still in the
    # commit that added it, and that commit is what a push publishes.
    patches = git("log", "--format=" + marker, "-p", "-m", "--root", "--full-history",
                  *DIFF_OPTIONS, "--stdin", data=revisions)
    if hits(patches, values):
        for record in patches.split(RECORD)[1:]:
            for where, found in added_line_findings(record, values):
                findings.append((f"commit {record[:12].decode('ascii')}: {where}", found))
    return findings


def run(mode: str, argument: str | None) -> int:
    values = load_values()
    _, shown = list_path()
    if not values:
        why = "there is no local list at" if values is None else "the local list holds no value:"
        print(f"Private-values guard: NOT ARMED - {why} {shown}. Nothing was checked. "
              f"(One value per line; {LIST_ENV} names another file.)", file=sys.stderr)
        return 0
    if mode == "staged":
        findings, what = check_staged(values), "the staged change"
    elif mode == "message":
        if not argument:
            raise GuardError("the commit-message file was not named.")
        findings, what = check_message(argument, values), "the commit message"
    else:
        findings, what = check_push(sys.stdin.buffer.read(), values), "what is being pushed"
    if not findings:
        return 0
    print(f"Blocked: a value on the local private list ({shown}) is in {what}.", file=sys.stderr)
    for where, lines in findings[:MAX_FINDINGS_SHOWN]:
        entries = ", ".join(str(line) for line in sorted(set(lines)))
        print(f"  {where}  (list line {entries})", file=sys.stderr)
    if len(findings) > MAX_FINDINGS_SHOWN:
        print(f"  ... and {len(findings) - MAX_FINDINGS_SHOWN} more.", file=sys.stderr)
    print("The value itself is not printed. Use a made-up value of the same shape "
          "(a paper account keeps its leading 'D').", file=sys.stderr)
    if mode == "pre-push":
        print("Removing it at the branch tip is not enough: the commit that added it is "
              "pushed as well.", file=sys.stderr)
    return 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("mode", choices=("staged", "message", "pre-push"))
    parser.add_argument("arguments", nargs="*")
    args = parser.parse_args()
    try:
        return run(args.mode, args.arguments[0] if args.arguments else None)
    except (GuardError, OSError, UnicodeError, ValueError) as exc:
        print(f"Private-values guard failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
