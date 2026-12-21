---
paths:
  - "internal/controller/**"
---

# A controller's watch of its ControlPlane

- A pass reads its `ControlPlane` only through its controller's copy, `…Reads` beside its `SetupWithManager`, made right after the cached read; Lifecycle has none, and wakes for every update ([decision](../../docs/decisions/a-controller-wakes-for-what-it-reads.md)).
- A new read adds its field to that copy, and to what wakes the controller.
  An own field that the next pass only writes back, or compares to skip a write, is cleared in `…Wakes` instead, under a comment that names the function of the pass that shows it.
- The controller's test in `wake_internal_test.go` lists every field that wakes it, written from what the pass reads, never taken from the code.
