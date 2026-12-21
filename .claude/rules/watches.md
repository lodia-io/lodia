---
paths:
  - "internal/controller/**"
---

# A controller's watch of its ControlPlane

- A pass reads its `ControlPlane` only through its controller's copy, `…Reads` beside its `SetupWithManager`, made right after the cached read ([decision](../../docs/decisions/a-controller-wakes-for-what-it-reads.md)).
  componentcredential and the Datastore's sampler read it whole, and Lifecycle has no copy and wakes for every update.
- A new read adds its field to that copy, and to what wakes the controller unless `…Wakes` clears it under a comment that says why.
  It clears an own field that the next pass only writes back or compares to skip a write, and in Health what waits for the `Period`.
- A pass that leaves work undone, as after a conflict, ends with an error or a requeue: the event of a write, its own or another's, may wake nothing.
- The controller's test in `wake_internal_test.go` lists every field that wakes it, written from what the pass reads, never taken from the code.
