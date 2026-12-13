# `todo.md` holds only what waits on a condition, and each item opens with it

Decided 2026-11-24.

## Decision

- An item opens with the condition that ends its wait: a release, an upstream fix, a need that has not come.
  Then it says what to do, and names the files, the tests and the `@todo` markers that change.
- Work that can start now is no item.
  It goes to the task's author, who places it in the plan.
- An ask of another project waits for the maintainer's word.
  One that nothing in Lodia waits on stands under "Asks of other projects".
- The change that fixes an item removes it, and its `@todo` markers with it.

## Why

- Before this the file held 83 items: 56 could start, 5 were obsolete and 22 waited.
  A file that mixes them cannot say what is owed.
- One of the 56 was a defect: after a certain edit of a class, etcd-druid's schema refused the `Etcd` of every tenant on it.
  It stood there for almost two weeks, and nothing marked it.

## Rejected

- **An inbox for every finding, sorted when the task ends:** the sorting did not keep up.
- **A mark on each item, "waits" or "can start":** what can start would still lie there, and a defect with it.

## Consequences

- A finding that can start is in the repository only once its task is.
  Until then it is in the report to the task's author.
- A workaround's `@todo` in the code and its item are a pair, and the item holds the condition that undoes it.

## Code

- `todo.md`, and `.claude/rules/todo.md`, the rule for editing it.
- `CLAUDE.md`, "Working from a task" — where a finding goes.
  No test holds any of this.
