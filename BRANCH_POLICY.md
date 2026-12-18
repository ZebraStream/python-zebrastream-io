# Branch policy

## All branches

Never commit secrets or private data, even temporarily.

## Trunk (`main`)

The trunk is the repository's primary integration branch, currently `main`.
The rules below apply to every commit newly added to trunk history, regardless
of how it gets there. Work-in-progress commits do not need to follow these
rules unless they become part of trunk history.

### Repository contents

Track only files intended to be maintained in the repository. Keep scratch
files, local-only configuration, logs, and incidental build outputs out of
trunk history, even if a later commit removes them.

Code, tests, and documentation must work from a clean checkout with the
documented setup. They must not depend on untracked or ignored workspace
files. Repository-local references must resolve to tracked files or to outputs
produced by documented steps.

### Commit structure

Give each change commit one reviewable intent or theme. Keep related
implementation, tests, and documentation together. Prefer mid-size commits,
but judge scope by intent, not line count. Keep a small change in its own
commit only when it is meaningful on its own.

Preserve the accepted changes, not the sequence of attempts that produced
them. Fold fixups and superseded revisions into the changes they belong to.
Retain dependent commits only when each serves a distinct purpose worth
reviewing separately. A reviewer should not have to trace overwritten changes
to understand what is landing.

Trunk history is linear and append-only. Every update must be a fast-forward,
and no merge commits may be added to trunk history.

### Commit messages

Use a Conventional Commit headline, followed by a blank line and a bullet-list
body. State the intent in the headline. Use the bullets to describe the
substantive changes in the commit and explain why where it is not obvious.
Commit messages feed the changelog: describe what landed, not how the working
branch evolved.

### Changelog updates

Changelog entries are optional while work is in progress. When preparing
a candidate for trunk, update `CHANGELOG.md` under `[Unreleased]` for
notable changes in the final candidate. Treat any draft entries as notes:
revise or omit them to match what will land. Include the changelog update
with the change it describes so both are reviewed together.
