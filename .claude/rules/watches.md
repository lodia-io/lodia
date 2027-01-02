---
paths:
  - "internal/controller/**"
  - "internal/etcd/members/**"
---

# A controller's watch of its ControlPlane

- A pass starts with `Begin` ([conditions.md](conditions.md)), and reads its `ControlPlane` only through its controller's copy, `…Reads` beside its `SetupWithManager`, made right after the cached read ([decision](../../docs/decisions/a-controller-wakes-for-what-it-reads.md)).
  componentcredential and etcd's sampler read it whole.
  The builder has no copy either, and wakes for every update but one that changes only messages of its own conditions, which `ownWatch` in `internal/controller/controlplane` names; the Backup reconciler has the same over its `Backup`.
  So a new condition of either is named there, and no pass of theirs leaves its next step to such a message.
  A run of its PKI goes by a copy too, `reads` in `internal/controller/pki/answer.go`, and what is in that copy is what brings the next run.
  A write of `status` goes over the whole object, as it was read or newer (`statuswrite.Write`), so an own field that a pass does not decide by stays out of the copy.
- A new read of a run of PKI adds its field to `reads`, or its object to `inputs`: no other change of it brings a run.
  The reader that the tests of `internal/controller/pki` hand to a run fails for an object that is not there.
- A new read adds its field to that copy, and to what wakes the controller unless `…Wakes` clears it under a comment that says why.
  It clears a field whose change alone cannot change what the pass does.
  It clears an own field where no pass that changes it leaves its next step to that event.
  Each such pass goes on with what it wrote, or ends with an error, a time to come back, or a wait for another field that wakes.
  Walk every exit before you clear one.
  In Health it also clears what waits for the `Period`.
- A pass may leave its next step to the event of an object that it watches, or of a field that its `…Wakes` keeps.
  Any other work left undone, as after a conflict, ends with an error or a requeue: another write of the `ControlPlane` may wake nothing.
- The controller's test in `wake_internal_test.go` lists every field that wakes it, written from what the pass reads, never taken from the code.
