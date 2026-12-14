# A test is for a fault

Decided 2026-12-14.

## Decision

- **Each test notices a change of the code that no other test does.**
  Whoever writes it makes that change and sees the test red.
- **One property has one test,** the one that shows the fault most clearly and runs fastest.
- **No test of somebody else's code,** unless Lodia rests on the behaviour and nothing else would notice that it changed.
- **A bound on memory or time is a round figure with slack,** held by one measurement and never derived from how Go stores a map.

## Why

- A test that repeats another finds nothing.
  It still runs on every pull request, and every change of the code has to change it, too.
- Lines of test do not say what is held.
  With 4.4 of them for each line of code, a tenth held nothing of their own, while nothing held some forty places.
  One of those kept a tenant's rotation from replacing the CAs of its neighbours.

## Rejected

- **A figure of coverage:** a test that runs through a line need not look at what it does.
  The line that keeps a rotation from the neighbours ran in every test of a rotation, and none of them looked at a neighbour.
- **Faults made by a program, in CI:** thousands of them take hours, and each that no test notices wants a person to say whether it matters.
  They are a tool for an audit.
- **Every case as an envtest, close to production:** what a table holds in milliseconds takes seconds there, and a failure says less.

## Consequences

- Code that loses its reason takes its tests along.
- A refactoring that breaks many tests at once shows that they hold one property.

## Code

- `.claude/rules/tests.md` — the rule for whoever writes a test.
- `testdata/render` in `internal/controller/tenant` and `internal/controller/workloads` — the golden files, which hold each render whole.
