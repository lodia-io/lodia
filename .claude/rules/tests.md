---
paths:
  - "**/*_test.go"
  - "**/testdata/**"
---

# Tests

- A test is for a fault: before you write one, name the change of the code that it notices and no other test does ([decision](../../docs/decisions/a-test-is-for-a-fault.md)).
  Make that change, see the test red, and take the change back.
- One property has one test, the one that shows the fault most clearly and runs fastest: a row before a new test, a unit test before an envtest.
- No test of Go, net/http, Kubernetes or etcd-druid, unless Lodia rests on the behaviour and nothing else would notice that it changed.
- A bound on memory or time is a round figure with slack, held by one measurement.
- A golden file holds the render.
  A test beside it is for a rule that nobody would see in a diff of it: a root that can be written, a policy that opens too much.
- No test of a state that the schema refuses or that only an older Lodia left, and none of the tests' own helpers, but for one whose fault would hide a failure.
- A test that asks for a pass of its own pauses the tenant first, and its client hides the pause (`unpaused`): else the suite's manager passes at the same time.
  Then one of the two may get a conflict, and the test's pass answers with `consistency.Stale`.
  A helper whose pass may run beside the manager's repeats such a pass, so that the test checks the one that decides.
- A tenant that the builder passes over and a test pauses from its creation begins with `DatastoreFinalizer`.
  Else the pass's own patch of the finalizer answers with the real pause, which `unpaused` does not hide, and the pass ends as paused.
- A reconciler that a test builds as a literal has no record, so it begins every pass on whatever its cache shows (`testenv.Behind`, `testenv.Lagging` and `testenv.Records` are for tests of the record).
- A builder tells another's apply of the fields that it applied itself only by the second ([decision](../../docs/decisions/a-pass-starts-from-the-cache.md)).
  So a test that has two operators in turn builds each one anew, as a new leader starts.
- A UID of a test's own choosing belongs to that test alone.
  `internal/statuswrite` keeps the answer to a write in the process for ten seconds by the object's UID, and its writers take turns by it.
  So two tests that share a UID would meet what the other left.
- In a package whose tests run in parallel a new one says `t.Parallel()` and has a namespace of its own.
  It runs alone only where it measures what the whole process shares, such as its allocations, or changes what there is once for all, such as a Node, a CRD or an admission policy.
- No test rests on a pass being quick: beside other tests and packages one takes ten seconds and more.
  So a window of time that a pass has to fall into is an hour wide.
  A test's own clock goes on from the real time where that is later than its own, since the API server stamps what a pass writes with the real one.
- A test of the rehearsal has a fleet of its own (`onStage`), since the rehearsal counts the copies in every namespace that its client shows.
- An API server that a test starts beside other tests comes from `testenv.APIServer`, with ports of its own (`testetcd.Port`).
  Envtest picks a free one a second before its server takes it, and the server of another test may have it by then and answer envtest's `/healthz`.
- Whoever waits for silence waits longer than the period of what could break it.
- The name says what holds, the message says what is wrong, and there is no comment.
