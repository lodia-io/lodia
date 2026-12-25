# A comment says what the code cannot, at the line that it is about

Decided 2026-12-13.

## Decision

- A comment holds what nobody would guess from the code.
  That is a limit of etcd, an order of writes that must hold, an attack, a defect upstream, or why the obvious way was not taken.
- It stands at the line that would surprise, not above the function.
- What the code, a name, a test or a decision says already needs none, and an exported name needs none for its own sake.
- A test has none but an `@todo` or a directive: its name and its messages say what it holds.
  `test/docs` fails on any other.
- A claim about Kubernetes, etcd or a neighbour keeps its source, at a version.
- `test/docs` fails on a sentence of more than 30 words and on a comment of more than 80, links not counted.
- A line of a comment breaks only between sentences, and short sentences share one.
  A link of a long sentence stands on a line of its own.
- The comments of `api/v1alpha1` are the API reference, which `kubectl explain` prints, so they may be longer.

## Why

- Whoever changes a line reads that line, not a paragraph forty lines above it.
- The code outside the tests and `api/v1alpha1` held 53,500 words of comments, no more for its size than Cluster API has.
  But more than half of them stood above private functions and told what those do.
  Only 3% stood inside a function, where Cluster API has half of its own.
- A paragraph that retells the code goes stale without a failing test.
- A limit that a test holds keeps comments short when nobody remembers why they are, as it does for [the docs](documentation-site.md).
- The lines of the code have no limit here, and a comment broken at 80 columns left a word or two alone on many a line.

## Rejected

- **A linter that wants a comment on each exported name:** it asks for the very comments that repeat the name.
- **Reasons in commit messages alone:** whoever changes the line would have to look for them, and a squash buries them.
- **Reasons in decisions alone:** a decision is about a choice, and a limit of one line has no place there.

## Consequences

- Some reasons stand in one comment and nowhere else.
  Whoever removes a comment first asks where its reason stands.
- Whoever raises the version of a dependency looks up the comments that cite it by its name, since most cite the version at which they were written.

## Code

- `test/docs/comments_test.go` — the limits, where a line breaks, and that a test has no comment.
- `.claude/rules/comments.md` — the rule for whoever writes one.
