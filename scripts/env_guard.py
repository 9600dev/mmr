#!/usr/bin/env python3
"""Refuse dotenv credentials in the index or history being pushed.

Only Git pathname metadata is read; file contents are never inspected or printed.
The native pre-push hook supplies every ref update on stdin. Checking full
reachable history also catches a credential file deleted before the branch tip.

A push that passes is then handed to scripts/private_values_guard.py, which
reads what the pushed commits ADD against a local list of the operator's
private values (that guard reads contents; this one never does).
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys


def git(*args: str, data: bytes | None = None) -> bytes:
    result = subprocess.run(
        ["git", "--no-replace-objects", *args],
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(f"Git {args[0]} failed; credential safety could not be checked.")
    return result.stdout


def forbidden_paths(raw: bytes) -> list[bytes]:
    return sorted({
        path
        for path in raw.split(b"\0")
        if any(
            part != b".env.example"
            and (part == b".env" or part.startswith(b".env."))
            for part in path.split(b"/")
        )
    })


def pushed_tips(raw: bytes) -> list[str]:
    tips = set()
    for line in raw.splitlines():
        fields = line.split()
        if len(fields) != 4:
            raise RuntimeError("Malformed pre-push ref update; refusing to push.")
        local_oid, remote_oid = fields[1], fields[3]
        if not all(re.fullmatch(rb"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", oid)
                   for oid in (local_oid, remote_oid)):
            raise RuntimeError("Malformed pre-push object ID; refusing to push.")
        if set(local_oid) == {ord("0")}:
            continue  # Deleting a remote ref sends no new history.
        # Peel annotated tags and refuse objects with no inspectable commit tree.
        commit = git("rev-parse", "--verify", local_oid.decode() + "^{commit}")
        tips.add(commit.strip().decode("ascii"))
    return sorted(tips)


def private_values_status(updates: bytes) -> int:
    """Hand the same ref updates to the private-values guard beside this file.

    git runs ONE pre-push hook, and the installed one names this script, so the
    second push-time check is reached from here: a clone that installed the
    hook before that guard existed gets it without installing anything again.
    """
    sibling = os.path.join(os.path.dirname(os.path.abspath(__file__)), "private_values_guard.py")
    if not os.path.isfile(sibling):
        print("Private-values guard: NOT ARMED - scripts/private_values_guard.py is not in "
              "this checkout. Nothing was checked for private values.", file=sys.stderr)
        return 0
    return subprocess.run([sys.executable, sibling, "pre-push"], input=updates, check=False).returncode


def say_whether_the_suite_passed() -> None:
    """A push is never stopped for this: it only says so (a deploy is: docker.sh)."""
    sibling = os.path.join(os.path.dirname(os.path.abspath(__file__)), "suite_gate.py")
    if os.path.isfile(sibling):
        asked = subprocess.run([sys.executable, sibling, "check"], capture_output=True, text=True, check=False)
        if asked.returncode == 1:
            print("NOTE (the push goes on): " + (asked.stderr.strip() or "the suite gate could not answer"), file=sys.stderr)


def check(mode: str, updates: bytes = b"") -> int:
    if mode == "staged":
        paths = git("ls-files", "--cached", "-z")
    else:
        tips = pushed_tips(updates)
        if not tips:
            return 0
        if git("rev-parse", "--is-shallow-repository").strip() == b"true":
            raise RuntimeError("Full history is required for the credential guard; unshallow before pushing.")
        paths = git(
            "log", "--format=", "--name-only", "-z", "--root", "-m",
            "--full-history", "--no-renames", "--diff-filter=ACMT", "--stdin",
            data=("\n".join(tips) + "\n").encode("ascii"),
        )
    blocked = forbidden_paths(paths)
    if not blocked:
        return 0
    print("Blocked: .env credentials must not be committed or pushed.", file=sys.stderr)
    for path in blocked:
        print(f"  {os.fsdecode(path)!r}", file=sys.stderr)
    if mode == "staged":
        print("Remove these paths from the Git index while keeping your local files.", file=sys.stderr)
    else:
        print("Remove these paths from every affected commit; deleting them at HEAD is insufficient.", file=sys.stderr)
    print("Only .env.example is allowed, and it must contain placeholders.", file=sys.stderr)
    return 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("staged", "pre-push"))
    parser.add_argument("remote_args", nargs="*")
    args = parser.parse_args()
    try:
        if args.mode == "staged":
            return check(args.mode)
        updates = sys.stdin.buffer.read()
        refused = check(args.mode, updates) or private_values_status(updates)
        if not refused:
            say_whether_the_suite_passed()
        return refused
    except (OSError, RuntimeError, UnicodeError) as exc:
        print(f"Credential guard failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
