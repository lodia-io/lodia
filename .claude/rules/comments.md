---
paths:
  - "**/*.go"
---

# Comments in the code

- A comment says what nobody would guess from the code, at the line that it is about: a limit, an order that must hold, an attack, a defect upstream, why not the obvious way ([decision](../../docs/decisions/comments-say-what-code-cannot.md)).
- No comment on what the code, a name, a test, a message or a linked decision says; an exported name needs none for its own sake.
- A sentence has at most 30 words and a comment at most 80, links not counted: `go test ./test/docs` names each that is longer.
- A line breaks only between sentences, never inside one at 80 columns.
  Short sentences share a line of up to some 120 characters, and a link of a long one stands on the next line.
- A claim about Kubernetes, etcd or a neighbour carries its source at a version, and goes with it.
- Before a comment goes, ask where its reason stands: some stand nowhere else.
- No comment in a test but an `@todo` or a directive: its name and its messages say what it holds.
  `go test ./test/docs` names each.
- How things are now: no history, no measurements, no numbers of pull requests; those belong in the commit message.
