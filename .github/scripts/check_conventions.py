#!/usr/bin/env python3
"""Check commit message and pull request title conventions.

Commits must follow Conventional Commits. Pull request titles must NOT,
because GitHub may copy the PR title into the merge commit body and
release-please would then list the same change twice.

Modes:
  * PR mode (default): reads PR_TITLE, PR_HEAD_REF, PR_AUTHOR and PR_RANGE
    from the environment (or --title/--head-ref/--author/--range) and checks
    the title plus every commit in the range.
  * ``--commit-msg-file PATH``: checks one commit message file (used by the
    pre-commit ``commit-msg`` hook).

Standard library only.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

TYPES = "feat|fix|perf|revert|docs|build|chore|ci|refactor|style|test"
PREFIX = rf"(?:{TYPES})(?:\([a-z0-9._/-]+\))?!?:"
COMMIT_RE = re.compile(rf"^{PREFIX} \S.*")
TITLE_PREFIX_RE = re.compile(rf"^{PREFIX}", re.IGNORECASE)

RANGE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]*\.\.[0-9a-f]{7,40}$")

RELEASE_PLEASE_PREFIX = "release-please--"
DEPENDABOT_AUTHOR = "dependabot[bot]"

COMMIT_HELP = (
    "Commit headlines must follow Conventional Commits: "
    "'<type>(<optional scope>)!: <description>' with type one of "
    f"{TYPES.replace('|', ', ')}."
)


def check_commit_headline(headline: str, *, is_merge: bool = False) -> list[str]:
    """Return the problems found in one commit headline (empty if valid)."""
    if is_merge or headline.startswith("Merge "):
        return [
            f"Merge commit found: {headline!r}. Do not merge main into your "
            "branch; rebase it instead (git fetch origin && "
            "git rebase origin/main) and force-push with --force-with-lease."
        ]
    if headline.startswith(("fixup!", "squash!", "amend!")):
        return [
            f"Fixup/squash commit found: {headline!r}. Fold it into the "
            "commit it fixes (git rebase -i --autosquash origin/main)."
        ]
    if not COMMIT_RE.match(headline):
        return [
            f"Commit headline is not a Conventional Commit: {headline!r}. {COMMIT_HELP}"
        ]
    return []


def check_pr_title(title: str) -> list[str]:
    """Return the problems found in a PR title (empty if valid)."""
    if TITLE_PREFIX_RE.match(title.strip()):
        return [
            f"PR title must be a plain English sentence, without a "
            f"Conventional Commits prefix: {title!r}. GitHub may copy the PR "
            "title into the merge commit body, and release-please would then "
            "list the change twice. Example: 'Fix null handling in "
            "is_complete on Polars' instead of 'fix(polars): ...'."
        ]
    return []


def check_commit_message_file(path: str) -> list[str]:
    """Check the headline of a commit message file.

    Only regular files inside the repository's git directory are accepted
    (that is where git writes COMMIT_EDITMSG for commit-msg hooks).
    """
    git_dir = Path(
        subprocess.run(
            ["git", "rev-parse", "--absolute-git-dir"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
    ).resolve()
    resolved = Path(path).resolve()
    if not resolved.is_file() or not resolved.is_relative_to(git_dir):
        raise ValueError(f"commit message file must be a regular file inside {git_dir}")
    with resolved.open(encoding="utf-8") as fh:
        for line in fh:
            line = line.rstrip("\n")
            if line.startswith("#"):
                continue
            return check_commit_headline(line.strip())
    return ["Empty commit message."]


def list_range_commits(rev_range: str) -> list[tuple[str, bool]]:
    """Return (headline, is_merge) for every commit in ``rev_range``."""
    if not RANGE_RE.match(rev_range):
        raise ValueError(
            f"invalid commit range {rev_range!r}; expected '<base>..<40-hex sha>'"
        )
    out = subprocess.run(
        ["git", "log", "--format=%P%x1f%s", "--end-of-options", rev_range],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    commits = []
    for line in out.splitlines():
        parents, _, subject = line.partition("\x1f")
        commits.append((subject, len(parents.split()) > 1))
    return commits


def check_pull_request(
    *,
    title: str,
    head_ref: str,
    author: str,
    commits: Sequence[tuple[str, bool]],
) -> list[str]:
    """Run every PR check and return all problems found."""
    if head_ref.startswith(RELEASE_PLEASE_PREFIX):
        return []
    problems: list[str] = []
    if author != DEPENDABOT_AUTHOR:
        problems += check_pr_title(title)
    for headline, is_merge in commits:
        problems += check_commit_headline(headline, is_merge=is_merge)
    return problems


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--commit-msg-file")
    parser.add_argument("--title", default=os.environ.get("PR_TITLE", ""))
    parser.add_argument("--head-ref", default=os.environ.get("PR_HEAD_REF", ""))
    parser.add_argument("--author", default=os.environ.get("PR_AUTHOR", ""))
    parser.add_argument(
        "--range", dest="rev_range", default=os.environ.get("PR_RANGE", "")
    )
    args = parser.parse_args(argv)

    try:
        if args.commit_msg_file:
            problems = check_commit_message_file(args.commit_msg_file)
        else:
            if not args.rev_range:
                parser.error("a commit range is required (PR_RANGE or --range)")
            problems = check_pull_request(
                title=args.title,
                head_ref=args.head_ref,
                author=args.author,
                commits=list_range_commits(args.rev_range),
            )
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    for problem in problems:
        print(f"error: {problem}", file=sys.stderr)
    if problems:
        print(f"\n{len(problems)} convention violation(s) found.", file=sys.stderr)
        return 1
    print("Conventions OK.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
